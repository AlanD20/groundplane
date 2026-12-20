package backingchange

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// BAK-24: restart recovery must retain the exact potential writer and must
// absorb an acknowledgement replay without granting another effect.
func TestCutoverRetainsExactAuthorityAcrossLostReceipts(t *testing.T) {
	t.Parallel()
	plan := cutoverPlan(t, true)
	candidate := RuntimeGeneration{Runtime: cutoverReference("a"), VolumeID: plan.CandidateVolume}
	commit := cutoverReference("b")
	cutover := newTestCutover(t, plan)
	for _, step := range []Step{VerifyCandidate, FenceOriginal, VerifyFinalData, EnableCandidate, SwitchEndpoint, VerifyServing} {
		granted, err := cutover.Begin(plan)
		if err != nil {
			t.Fatalf("grant %s: %v", step, err)
		}
		granted = reopenCutover(t, plan, granted)
		if granted.Pending.Step != step {
			t.Fatalf("granted %s before %s", granted.Pending.Step, step)
		}
		if _, err := granted.Begin(plan); err == nil {
			t.Fatal("an in-flight effect allowed a second grant")
		}
		if earlier := len(cutover.Receipts); earlier != 0 {
			replayed, err := granted.Acknowledge(plan, cutover.Receipts[earlier-1])
			if err != nil || len(replayed.Receipts) != earlier || replayed.Pending == nil ||
				*replayed.Pending != *granted.Pending {
				t.Fatalf("replay changed the in-flight %s grant: %#v, %v", step, replayed, err)
			}
		}
		writer, possible, err := granted.PotentialWriter(plan)
		wantWriter := originalGeneration(plan)
		switch step {
		case VerifyFinalData:
			wantWriter = RuntimeGeneration{}
		case EnableCandidate, SwitchEndpoint, VerifyServing:
			wantWriter = candidate
		}
		if err != nil || writer != wantWriter || possible != (wantWriter != (RuntimeGeneration{})) {
			t.Fatalf("%s in flight: writer = %#v, %t, %v; want %#v", step, writer, possible, err, wantWriter)
		}
		mayHaveAccepted, err := granted.CandidateMayHaveAcceptedWrites(plan)
		if err != nil || mayHaveAccepted != (wantWriter == candidate) {
			t.Fatalf("%s in flight: candidate may have accepted writes = %t, %v", step, mayHaveAccepted, err)
		}

		receipt := cutoverReceipt(*granted.Pending)
		switch step {
		case VerifyCandidate:
			receipt.Observed = candidate
		case FenceOriginal:
			receipt.FinalCommit = commit
		case VerifyFinalData:
			if receipt.Effect.FinalCommit != commit {
				t.Fatal("final-data grant lost the fenced commit boundary")
			}
		case SwitchEndpoint, VerifyServing:
			if receipt.ObservedEndpointEpoch != plan.EndpointEpoch+1 {
				t.Fatalf("%s did not bind the exact new endpoint generation", step)
			}
		}
		foreign := receipt
		foreign.Effect.Plan.ID = ids.New(ids.KindPlan)
		if _, err := granted.Acknowledge(plan, foreign); err == nil {
			t.Fatal("receipt from another plan advanced the cutover")
		}
		cutover, err = granted.Acknowledge(plan, receipt)
		if err != nil {
			t.Fatalf("acknowledge %s: %v", step, err)
		}
		cutover = reopenCutover(t, plan, cutover)
		replayed, err := cutover.Acknowledge(plan, receipt)
		if err != nil || len(replayed.Receipts) != len(cutover.Receipts) || replayed.Pending != nil {
			t.Fatalf("replay %s advanced the cutover: %#v, %v", step, replayed, err)
		}
		changed := receipt
		changed.Proof = cutoverReference("d")
		if _, err := cutover.Acknowledge(plan, changed); err == nil {
			t.Fatalf("accepted changed replay of %s", step)
		}
	}
	if _, err := cutover.Begin(plan); err == nil {
		t.Fatal("completed cutover granted new work")
	}
}

// BAK-23, BAK-24: evidence from a different runtime or final commit boundary
// must never let a replacement obtain write authority.
func TestCutoverRejectsWrongGenerationAndMissingFinalCommit(t *testing.T) {
	t.Parallel()
	plan := cutoverPlan(t, true)
	cutover := newTestCutover(t, plan)
	granted, err := cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	verified := cutoverReceipt(*granted.Pending)
	verified.Observed.Runtime = *plan.PriorRuntime
	if _, err := granted.Acknowledge(plan, verified); err == nil {
		t.Fatal("original runtime was accepted as candidate on the new volume")
	}
	verified.Observed.Runtime = cutoverReference("c")
	cutover, err = granted.Acknowledge(plan, verified)
	if err != nil {
		t.Fatal(err)
	}
	granted, err = cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	fenced := cutoverReceipt(*granted.Pending)
	if _, err := granted.Acknowledge(plan, fenced); err == nil {
		t.Fatal("original fence was accepted without its final commit")
	}
	fenced.FinalCommit = cutoverReference("a")
	cutover, err = granted.Acknowledge(plan, fenced)
	if err != nil {
		t.Fatal(err)
	}
	granted, err = cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	final := cutoverReceipt(*granted.Pending)
	final.Effect.FinalCommit = cutoverReference("b")
	if _, err := granted.Acknowledge(plan, final); err == nil {
		t.Fatal("candidate verification replaced the fenced commit boundary")
	}
	final = cutoverReceipt(*granted.Pending)
	final.Observed.Runtime = cutoverReference("b")
	if _, err := granted.Acknowledge(plan, final); err == nil {
		t.Fatal("final-data proof transferred authority to another candidate")
	}
	granted.Receipts[1].FinalCommit = cutoverReference("b")
	if _, err := granted.CandidateMayHaveAcceptedWrites(plan); err == nil {
		t.Fatal("stored verification grant was accepted with a different predecessor commit")
	}
}

// BAK-22, BAK-24: a verified absent predecessor does not create an old writer
// or a commit boundary, and stale proxy observations cannot publish serving.
func TestCutoverWithMissingPrimaryRequiresExactEndpointObservation(t *testing.T) {
	t.Parallel()
	plan := cutoverPlan(t, false)
	cutover := newTestCutover(t, plan)
	if _, possible, err := cutover.PotentialWriter(plan); err != nil || possible {
		t.Fatalf("missing primary was treated as a writer: %t, %v", possible, err)
	}
	for _, step := range []Step{VerifyCandidate, FenceOriginal, VerifyFinalData, EnableCandidate, SwitchEndpoint} {
		granted, err := cutover.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		receipt := cutoverReceipt(*granted.Pending)
		switch step {
		case VerifyCandidate:
			receipt.Observed.Runtime = cutoverReference("b")
		case FenceOriginal:
			foreign := receipt
			foreign.Observed.Runtime = cutoverReference("c")
			if _, err := granted.Acknowledge(plan, foreign); err == nil {
				t.Fatal("an unexpected predecessor was accepted against a missing-primary plan")
			}
		case SwitchEndpoint:
			stale := receipt
			stale.ObservedEndpointEpoch = plan.EndpointEpoch
			if _, err := granted.Acknowledge(plan, stale); err == nil {
				t.Fatal("previous endpoint generation was accepted as the switched generation")
			}
		}
		cutover, err = granted.Acknowledge(plan, receipt)
		if err != nil {
			t.Fatalf("acknowledge %s: %v", step, err)
		}
	}
}

func cutoverPlan(t *testing.T, hasOriginal bool) Plan {
	t.Helper()
	artifact := cutoverReference("a")
	absence := cutoverReference("b")
	plan := Plan{
		ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Operation: RestoreInstance, Mode: Managed, EndpointEpoch: 5, RecoveryPoint: ids.New(ids.KindRecoveryPoint), RestoreArtifact: &artifact,
		PriorVolume: ids.New(ids.KindVolume), PriorAbsence: &absence, CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput: cutoverReference("e"), Consumers: cutoverReference("f"),
	}
	if hasOriginal {
		original := cutoverReference("f")
		plan.PriorRuntime = &original
		plan.PriorAbsence = nil
		plan.Operation = RestoreDatabase
		plan.RestoreArtifact = nil
		plan.Database = "app"
	}
	return plan
}

func cutoverReference(digit string) workexecution.Input {
	return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(digit, 64)}
}

func newTestCutover(t *testing.T, plan Plan) Cutover {
	t.Helper()
	reference, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := plan.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	return cutover
}

func cutoverReceipt(effect Effect) Receipt {
	return Receipt{
		Effect:                effect,
		Observed:              effect.Target,
		Proof:                 cutoverReference("1"),
		ObservedEndpointEpoch: effect.EndpointEpoch,
	}
}

func reopenCutover(t *testing.T, plan Plan, cutover Cutover) Cutover {
	t.Helper()
	encoded, err := json.Marshal(cutover)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Cutover
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := decoded.Validate(plan); err != nil {
		t.Fatalf("validate reopened cutover: %v", err)
	}
	return decoded
}
