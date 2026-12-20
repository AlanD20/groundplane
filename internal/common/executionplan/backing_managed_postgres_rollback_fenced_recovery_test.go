package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackFencedRecoveryRequiresExactConsumedShutdown(t *testing.T) {
	t.Parallel()
	attempt, selected, artifact := managedPostgresRollbackAssignmentFixtureWithArtifact(t)
	cp0, grant, observed := managedPostgresRollbackFencedFixture(t, attempt, selected)
	grant.Replay = true
	actor := attempt.Executor
	actor.Generation++
	issued := attempt.Deadline.Add(time.Second)
	recovery := ManagedPostgresRollbackServingRecovery{
		Actor:      actor,
		Revision:   39,
		AdmittedAt: issued,
		ExpiresAt:  issued.Add(time.Minute),
	}
	scope := ManagedPostgresRollbackFencedRecoveryScope{
		Recovery:           recovery,
		PreflightRevision:  cp0.PreflightRevision,
		GrantRevision:      grant.Revision,
		DisabledRevision:   grant.Revision + 1,
		ShutdownRevision:   grant.Revision + 2,
		ShutdownAdmittedAt: observed.Candidate.FinishedAt,
	}
	observed.Recovery, observed.PreflightRevision = recovery, scope.PreflightRevision
	observed.DisabledRevision, observed.ShutdownRevision = scope.DisabledRevision, scope.ShutdownRevision
	observed.ShutdownAdmittedAt, observed.ObservedAt = scope.ShutdownAdmittedAt, issued.Add(time.Second)
	delivery, err := EncodeManagedPostgresRollbackFencedRecoveryDelivery(attempt, cp0, grant, scope)
	if err != nil {
		t.Fatal(err)
	}
	old, opened, admission, reopened, err := OpenManagedPostgresRollbackFencedRecoveryDelivery(delivery, actor)
	if err != nil || !workexecution.SameAssignment(old, attempt) || opened.PreflightRevision != cp0.PreflightRevision ||
		admission != grant || reopened != scope {
		t.Fatalf("recovered fence lost exact old attempt or consumed admissions: %v", err)
	}
	invalid := proto.CloneOf(delivery)
	invalid.Scope.ShutdownRevision = invalid.Scope.DisabledRevision
	if _, _, _, _, err := OpenManagedPostgresRollbackFencedRecoveryDelivery(invalid, actor); err == nil {
		t.Fatal("fence recovery accepted unordered action admissions")
	}
	invalid = proto.CloneOf(delivery)
	invalid.Grant.Replay = false
	if _, _, _, _, err := OpenManagedPostgresRollbackFencedRecoveryDelivery(invalid, actor); err == nil {
		t.Fatal("fence recovery exposed a fresh grant")
	}
	if _, _, _, _, err := OpenManagedPostgresRollbackFencedRecoveryDelivery(delivery, attempt.Executor); err == nil {
		t.Fatal("original Agent reopened replacement authority")
	}
	if err := ValidateManagedPostgresRollbackFencedRecoveryObservation(old, opened, admission, observed); err != nil {
		t.Fatal(err)
	}
	if ValidateManagedPostgresRollbackFencedObservation(old, opened, admission, observed) == nil {
		t.Fatal("ordinary fence validation accepted replacement evidence")
	}
	if _, err := EncodeManagedPostgresRollbackFencedReport(old, observed); err == nil {
		t.Fatal("encoded replacement evidence under the ordinary report")
	}
	for _, invalidStop := range []time.Time{scope.ShutdownAdmittedAt.Add(-time.Nanosecond), old.Deadline} {
		wrong := observed
		wrong.Candidate.FinishedAt = invalidStop
		if ValidateManagedPostgresRollbackFencedRecoveryObservation(old, opened, admission, wrong) == nil {
			t.Fatal("recovery credited a physical stop outside original action window")
		}
	}
	if !ValidManagedPostgresRollbackFencedRecordTime(old, observed, recovery.ExpiresAt) ||
		ValidManagedPostgresRollbackFencedRecordTime(old, observed, recovery.ExpiresAt.Add(time.Nanosecond)) {
		t.Fatal("fence receipt escaped its separate deadline")
	}
	report, err := EncodeManagedPostgresRollbackFencedRecoveryReport(old, observed)
	if err != nil {
		t.Fatal(err)
	}
	_, roundTrip, err := OpenManagedPostgresRollbackFencedRecoveryReport(report, actor)
	if err != nil || roundTrip != observed {
		t.Fatalf("fence readback lost exact consumed shutdown: %v", err)
	}
	proof, revised := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)}, int64(41)
	cp1 := cp0
	cp1.ReadRevision, cp1.CheckpointRevision, cp1.FenceRevision = revised, revised, revised
	cp1.FenceProof, cp1.Fenced = proof, &observed
	nextAt := observed.ObservedAt.Add(time.Second)
	nextLease := ManagedPostgresRollbackServingRecovery{
		Actor:      actor,
		Revision:   revised + 1,
		AdmittedAt: nextAt,
		ExpiresAt:  nextAt.Add(time.Minute),
	}
	next, err := EncodeManagedPostgresRollbackOriginalRecoveryDelivery(old, cp1, nextLease, artifact)
	if err != nil {
		t.Fatalf("late fence did not reopen for separately authorized original verification: %v", err)
	}
	ack, err := EncodeManagedPostgresRollbackFencedRecoveryAck(report, revised, proof, next)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := OpenManagedPostgresRollbackFencedRecoveryAck(ack, report)
	if err != nil || receipt.Revision != revised || receipt.Proof != proof || ack.GetOriginalRecovery() == nil {
		t.Fatalf("ack lost exact fence receipt or separately bounded verification lease: %v", err)
	}
	changed := proto.CloneOf(ack)
	changed.OriginalRecovery.Scope.Original.FenceRevision++
	if _, err := OpenManagedPostgresRollbackFencedRecoveryAck(changed, report); err == nil {
		t.Fatal("ack accepted an original verification for another checkpoint")
	}
	ClearManagedPostgresRollbackFencedRecoveryAck(ack)
	ClearManagedPostgresRollbackOriginalRecoveryDelivery(next)
	ClearManagedPostgresRollbackFencedRecoveryDelivery(delivery)
	if ack.GetOriginalRecovery() != nil || delivery.GetAssignment() != nil {
		t.Fatal("fence recovery retained protected nested evidence after cleanup")
	}
}
