package backingchange

import (
	"bytes"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestRuntimeChangeBindsServingAndRollbackToTransferredRuntime(t *testing.T) {
	plan := cutoverPlan(t, true)
	plan.Operation, plan.Database, plan.RecoveryPoint = ChangeRuntime, "", ""
	cutover := newTestCutover(t, plan)
	for _, step := range []Step{VerifyCandidate, FenceOriginal, VerifyFinalData, EnableCandidate} {
		var err error
		cutover, err = cutover.Begin(plan)
		if err != nil || cutover.Pending.Step != step {
			t.Fatalf("cannot begin %s: %v", step, err)
		}
		if step == EnableCandidate {
			break
		}
		receipt := cutoverReceipt(*cutover.Pending)
		if step == VerifyCandidate {
			receipt.Observed.Runtime = cutoverReference("1")
		}
		if step == FenceOriginal {
			receipt.FinalCommit = cutoverReference("2")
		}
		cutover, err = cutover.Acknowledge(plan, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	enable := cutoverReceipt(*cutover.Pending)
	if _, err := cutover.Acknowledge(plan, enable); err == nil {
		t.Fatal("private promoted standby was accepted as the serving runtime")
	}
	enable.Observed.Runtime = cutoverReference("3")
	bad := enable
	bad.Observed.VolumeID = plan.PriorVolume
	if _, err := cutover.Acknowledge(plan, bad); err == nil {
		t.Fatal("the predecessor data volume was accepted as candidate custody")
	}
	cutover, err := cutover.Acknowledge(plan, enable)
	if err != nil {
		t.Fatal(err)
	}
	writer, possible, err := cutover.PotentialWriter(plan)
	if err != nil || !possible || writer != enable.Observed {
		t.Fatalf("write authority still names the private standby: %+v %v", writer, err)
	}
	switching, err := cutover.Begin(plan)
	if err != nil || switching.Pending.Target != enable.Observed {
		t.Fatalf("endpoint switch did not bind the transferred runtime: %v", err)
	}
	rollback, err := PlanRollback(
		plan,
		switching,
		RollbackRequest{ID: ids.New(ids.KindPlan), EndpointEpoch: plan.EndpointEpoch,
			Retained: originalGeneration(plan), DiscardCandidateWrites: true},
	)
	if err != nil || rollback.Candidate != enable.Observed {
		t.Fatalf("rollback could not fence the serving runtime: %v", err)
	}
}

func TestPostgresReplicationProofBindsSourceCutoffAndExactCandidateReplay(t *testing.T) {
	plan := cutoverPlan(t, true)
	plan.Operation, plan.Database, plan.RecoveryPoint = ChangeRuntime, "", ""
	cutover, err := newTestCutover(t, plan).Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	verified := cutoverReceipt(*cutover.Pending)
	verified.Observed.Runtime = cutoverReference("a")
	cutover, err = cutover.Acknowledge(plan, verified)
	if err != nil {
		t.Fatal(err)
	}
	cutover, err = cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	durableFence := cutoverReceipt(*cutover.Pending)
	source := PostgresReplicationSource{Runtime: durableFence.Observed, ServerVersion: "16.12",
		Identity: postgres16protocol.ReplicationIdentity{
			SystemID: "18299960096999449599",
			Timeline: 3,
			FlushLSN: "FFFFFFFF/FFFFFFFA",
		}}
	cutoffID := ids.New(ids.KindPlan)
	sealed, finalCommit, err := CapturePostgresReplicationCutoff(plan, cutover, cutoffID, durableFence.Proof, source)
	if err != nil {
		t.Fatal(err)
	}
	wrongSource := source
	wrongSource.Runtime = verified.Observed
	if _, _, err := CapturePostgresReplicationCutoff(plan, cutover, cutoffID, durableFence.Proof, wrongSource); err == nil {
		t.Fatal("an unrelated runtime could set the canonical cutoff")
	}
	durableFence.FinalCommit = finalCommit
	fenced, err := cutover.Acknowledge(plan, durableFence)
	if err != nil {
		t.Fatal(err)
	}
	settling, err := fenced.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	before, after := source.Identity, source.Identity
	before.FlushLSN, after.FlushLSN = "FFFFFFFF/FFFFFFFD", "FFFFFFFF/FFFFFFFE"
	candidate := PostgresReplicationCandidate{Runtime: verified.Observed, StreamingFrom: source.Runtime,
		Replay: postgres16protocol.PhysicalReplay{Before: before, After: after, ServerVersion: "16.13",
			InRecovery: true, ReplayPauseState: "not paused", ReceiverStatus: "streaming", ReceiverTimeline: source.Identity.Timeline,
			ReceiverFlushLSN: "FFFFFFFF/FFFFFFFE", ReplayLSN: "FFFFFFFF/FFFFFFFA"}}
	for _, test := range []struct {
		name   string
		mutate func(*Cutover, *[]byte, *PostgresReplicationCandidate)
	}{
		{name: "exact accepted replay"},
		{name: "replay exactly one byte behind", mutate: func(_ *Cutover, _ *[]byte, replica *PostgresReplicationCandidate) {
			replica.Replay.ReplayLSN = "FFFFFFFF/FFFFFFF9"
		}},
		{name: "standby already promoted", mutate: func(_ *Cutover, _ *[]byte, replica *PostgresReplicationCandidate) {
			replica.Replay.InRecovery = false
		}},
		{name: "receiver not streaming", mutate: func(_ *Cutover, _ *[]byte, replica *PostgresReplicationCandidate) {
			replica.Replay.ReceiverStatus = "stopping"
		}},
		{name: "stream flush ahead of replay on different timeline", mutate: func(_ *Cutover, _ *[]byte, replica *PostgresReplicationCandidate) {
			replica.Replay.Before.Timeline = 2
		}},
		{name: "unrelated sender has same system ID", mutate: func(_ *Cutover, _ *[]byte, replica *PostgresReplicationCandidate) {
			replica.StreamingFrom.Runtime = cutoverReference("d")
		}},
		{name: "same storage as source", mutate: func(_ *Cutover, _ *[]byte, replica *PostgresReplicationCandidate) {
			replica.Runtime.VolumeID = source.Runtime.VolumeID
		}},
		{name: "altered persisted cutoff bytes", mutate: func(_ *Cutover, cutoff *[]byte, _ *PostgresReplicationCandidate) {
			*cutoff = bytes.Replace(*cutoff, []byte("FFFFFFFA"), []byte("FFFFFFF9"), 1)
		}},
		{name: "different durable write fence", mutate: func(cutover *Cutover, _ *[]byte, _ *PostgresReplicationCandidate) {
			cutover.Receipts = append([]Receipt(nil), cutover.Receipts...)
			cutover.Receipts[fenceOriginalIndex].Proof = cutoverReference("d")
			pending := *cutover.Pending
			pending.After = cutover.Receipts[fenceOriginalIndex].Proof
			cutover.Pending = &pending
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			progress, cutoff, replica := settling, sealed, candidate
			if test.mutate != nil {
				test.mutate(&progress, &cutoff, &replica)
			}
			encoded, reference, err := VerifyPostgresReplicationReplay(
				plan,
				progress,
				ids.New(ids.KindPlan),
				cutoff,
				replica,
			)
			if test.mutate != nil {
				if err == nil || encoded != nil || reference.ID != "" {
					t.Fatalf("unsafe candidate received a replay proof: %+v, %v", reference, err)
				}
				return
			}
			if err != nil || len(encoded) == 0 || reference.Validate() != nil {
				t.Fatalf("exact replay did not settle: %+v, %v", reference, err)
			}
			receipt := cutoverReceipt(*settling.Pending)
			receipt.Proof = reference
			if _, err := settling.Acknowledge(plan, receipt); err != nil {
				t.Fatalf("replay proof cannot acknowledge exact VerifyFinalData: %v", err)
			}
		})
	}
}
