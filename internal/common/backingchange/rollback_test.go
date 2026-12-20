package backingchange

import (
	"encoding/json"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestRollbackApprovalCoversPendingWriteAndEndpointGrants(t *testing.T) {
	t.Parallel()
	plan := cutoverPlan(t, true)
	forward := forwardThrough(t, plan, enableCandidateIndex)
	request := RollbackRequest{
		ID:            ids.New(ids.KindPlan),
		Retained:      originalGeneration(plan),
		EndpointEpoch: plan.EndpointEpoch,
	}
	preWrite, err := PlanRollback(plan, forward, request)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := forward.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PlanRollback(plan, pending, request); err == nil {
		t.Fatal("lost candidate enable receipt allowed rollback without post-write authorization")
	}
	if err := preWrite.ValidateForward(plan, pending); err == nil {
		t.Fatal("pre-write approval survived a later write grant")
	}
	request.DiscardCandidateWrites = true
	discard, err := PlanRollback(plan, pending, request)
	if err != nil {
		t.Fatal(err)
	}
	discardReference, err := discard.Reference()
	if err != nil {
		t.Fatal(err)
	}
	request.Reconciliation = cutoverReference("b")
	if _, err := PlanRollback(plan, pending, request); err == nil {
		t.Fatal("conflicting rollback choices were accepted")
	}
	request.DiscardCandidateWrites = false
	reconcile, err := PlanRollback(plan, pending, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reconcile.NewCutover(discardReference); err == nil {
		t.Fatal("discard approval authorized reconciliation")
	}
	switching, err := forwardThrough(t, plan, switchEndpointIndex).Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	request.EndpointEpoch++
	if _, err := PlanRollback(plan, switching, request); err != nil {
		t.Fatalf("lost switch receipt did not allow verified successor epoch: %v", err)
	}
	request.EndpointEpoch++
	if _, err := PlanRollback(plan, switching, request); err == nil {
		t.Fatal("rollback accepted an unrelated endpoint generation")
	}
	request.EndpointEpoch = plan.EndpointEpoch
	if _, err := PlanRollback(plan, forwardThrough(t, plan, verifyServingIndex), request); err == nil {
		t.Fatal("rollback accepted the stale endpoint after an acknowledged switch")
	}
	request.EndpointEpoch++
	request.Retained.VolumeID = ids.New(ids.KindVolume)
	if _, err := PlanRollback(plan, switching, request); err == nil {
		t.Fatal("rollback accepted a different retained volume")
	}
}

func TestRollbackReopensExactFenceReconciliationAndEndpointProof(t *testing.T) {
	t.Parallel()
	plan := cutoverPlan(t, true)
	rollback, err := PlanRollback(plan, forwardThrough(t, plan, len(steps)), RollbackRequest{
		ID: ids.New(ids.KindPlan), Retained: originalGeneration(plan),
		EndpointEpoch: plan.EndpointEpoch + 1, Reconciliation: cutoverReference("b"),
	})
	if err != nil {
		t.Fatal(err)
	}
	approved, err := rollback.Reference()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := rollback.NewCutover(approved)
	if err != nil {
		t.Fatal(err)
	}
	finalCommit := cutoverReference("e")
	for _, step := range []RollbackStep{FenceCurrent, VerifyOriginal, EnableOriginal, SwitchToOriginal, VerifyOriginalServing} {
		progress, err = progress.Begin(rollback)
		if err != nil {
			t.Fatal(err)
		}
		progress = reopenRollback(t, rollback, progress)
		effect := *progress.Pending
		if effect.Step != step {
			t.Fatalf("issued %s before %s", effect.Step, step)
		}
		if _, err := progress.Begin(rollback); err == nil {
			t.Fatalf("issued a new grant before %s receipt", step)
		}
		receipt := RollbackReceipt{
			Effect:                effect,
			Observed:              effect.Target,
			Proof:                 cutoverReference("c"),
			ObservedEndpointEpoch: effect.EndpointEpoch,
		}
		switch step {
		case FenceCurrent:
			if _, err := progress.Acknowledge(rollback, receipt); err == nil {
				t.Fatal("accepted fence without a final candidate commit")
			}
			receipt.FinalCommit = finalCommit
			wrongRuntime := receipt
			wrongRuntime.Observed = originalGeneration(plan)
			if _, err := progress.Acknowledge(rollback, wrongRuntime); err == nil {
				t.Fatal("fencing the predecessor satisfied the candidate fence")
			}
		case VerifyOriginal:
			if effect.FinalCommit != finalCommit {
				t.Fatal("verification lost the final candidate commit")
			}
			if _, err := progress.Acknowledge(rollback, receipt); err == nil {
				t.Fatal("accepted original verification without approved reconciliation")
			}
			receipt.VerifiedReconciliation = rollback.Request.Reconciliation
		case SwitchToOriginal:
			if effect.ExpectedEndpointEpoch != plan.EndpointEpoch+1 || effect.EndpointEpoch != plan.EndpointEpoch+2 {
				t.Fatal("rollback did not grant an exact atomic endpoint change")
			}
			stale := receipt
			stale.ObservedEndpointEpoch = effect.ExpectedEndpointEpoch
			if _, err := progress.Acknowledge(rollback, stale); err == nil {
				t.Fatal("old endpoint observation accepted as restored")
			}
		}
		progress, err = progress.Acknowledge(rollback, receipt)
		if err != nil {
			t.Fatal(err)
		}
		progress = reopenRollback(t, rollback, progress)
		replayed, err := progress.Acknowledge(rollback, receipt)
		if err != nil || len(replayed.Receipts) != len(progress.Receipts) || replayed.Pending != nil {
			t.Fatalf("%s receipt replay advanced progress: %#v, %v", step, replayed, err)
		}
		receipt.Proof = cutoverReference("d")
		if _, err := progress.Acknowledge(rollback, receipt); err == nil {
			t.Fatalf("accepted changed %s receipt", step)
		}
	}
	if _, err := progress.Begin(rollback); err == nil {
		t.Fatal("finished rollback issued another grant")
	}
}

func TestDirectRollbackBeforeCandidateVerification(t *testing.T) {
	t.Parallel()
	plan := cutoverPlan(t, true)
	plan.Mode, plan.Maintenance, plan.EndpointEpoch = Direct, true, 0
	forward := newTestCutover(t, plan)
	request := RollbackRequest{ID: ids.New(ids.KindPlan), Retained: originalGeneration(plan)}
	rollback, err := PlanRollback(plan, forward, request)
	if err != nil {
		t.Fatal(err)
	}
	reference, err := rollback.Reference()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := rollback.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	for range rollbackSteps {
		progress, err = progress.Begin(rollback)
		if err != nil {
			t.Fatal(err)
		}
		effect := *progress.Pending
		if effect.ExpectedEndpointEpoch != 0 || effect.EndpointEpoch != 0 {
			t.Fatal("direct rollback issued a managed endpoint generation")
		}
		if effect.Step == FenceCurrent &&
			(effect.Target.VolumeID != plan.CandidateVolume || effect.Target.Runtime != (workexecution.Input{})) {
			t.Fatal("fence lost the unverified candidate volume or guessed a runtime")
		}
		progress, err = progress.Acknowledge(
			rollback,
			RollbackReceipt{Effect: effect, Observed: effect.Target, Proof: cutoverReference("c")},
		)
		if err != nil {
			t.Fatal(err)
		}
	}
}

func forwardThrough(t *testing.T, plan Plan, count int) Cutover {
	t.Helper()
	progress := newTestCutover(t, plan)
	for range count {
		var err error
		progress, err = progress.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		receipt := cutoverReceipt(*progress.Pending)
		switch progress.Pending.Step {
		case VerifyCandidate:
			receipt.Observed.Runtime = cutoverReference("c")
		case FenceOriginal:
			receipt.FinalCommit = cutoverReference("a")
		}
		progress, err = progress.Acknowledge(plan, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	return progress
}

func reopenRollback(t *testing.T, plan RollbackPlan, progress RollbackCutover) RollbackCutover {
	t.Helper()
	raw, err := json.Marshal(progress)
	if err != nil {
		t.Fatal(err)
	}
	var decoded RollbackCutover
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := decoded.Validate(plan); err != nil {
		t.Fatalf("validate reopened rollback: %v", err)
	}
	return decoded
}
