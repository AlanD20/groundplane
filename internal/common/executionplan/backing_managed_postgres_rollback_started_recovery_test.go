package executionplan

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackStartedRecoveryReopensLateReadbackAndSwitchTakeover(t *testing.T) {
	t.Parallel()
	attempt, cp2, artifact := managedPostgresRollbackServingFixture(t)
	observed := *cp2.Started
	cp2.Switched, cp2.SwitchRevision, cp2.SwitchProof = nil, 0, workexecution.Input{}
	cp2.Started, cp2.StartedRevision, cp2.StartedProof = nil, 0, workexecution.Input{}
	cp2.CheckpointRevision = cp2.OriginalVerificationRevision
	effect, err := ManagedPostgresRollbackEnableEffect(cp2)
	if err != nil {
		t.Fatal(err)
	}
	admission := ManagedPostgresRollbackEnableAdmission{Effect: effect, Revision: observed.GrantRevision,
		AdmittedAt: cp2.OriginalVerified.ObservedAt, Replay: true, OriginalArtifact: artifact}
	actor := attempt.Executor
	actor.Generation++
	issued := attempt.Deadline.Add(time.Second)
	recovery := ManagedPostgresRollbackServingRecovery{
		Actor:      actor,
		Revision:   39,
		AdmittedAt: issued,
		ExpiresAt:  issued.Add(time.Minute),
	}
	observed.Recovery, observed.ObservedAt = recovery, issued.Add(time.Second)
	delivery, err := EncodeManagedPostgresRollbackStartedRecoveryDelivery(attempt, cp2, admission, recovery)
	if err != nil {
		t.Fatal(err)
	}
	old, opened, grant, lease, err := OpenManagedPostgresRollbackStartedRecoveryDelivery(delivery, actor)
	if err != nil || !workexecution.SameAssignment(old, attempt) ||
		opened.OriginalVerificationProof != cp2.OriginalVerificationProof ||
		lease != recovery ||
		!grant.Replay ||
		grant.Revision != observed.GrantRevision ||
		!bytes.Equal(grant.OriginalArtifact, artifact) {
		t.Fatalf("recovered start lost exact assignment, admission or artifact: %v", err)
	}
	if _, _, _, _, err := OpenManagedPostgresRollbackStartedRecoveryDelivery(delivery, attempt.Executor); err == nil {
		t.Fatal("original Agent reopened replacement authority")
	}
	unused := proto.CloneOf(delivery)
	unused.Grant.Replay = false
	if _, _, _, _, err := OpenManagedPostgresRollbackStartedRecoveryDelivery(unused, actor); err == nil {
		t.Fatal("recovery reopened fresh Start authority")
	}
	if err := ValidateManagedPostgresRollbackStartedRecoveryObservation(old, opened, grant, observed); err != nil {
		t.Fatal(err)
	}
	if ValidateManagedPostgresRollbackStartedObservation(old, opened, grant, observed) == nil {
		t.Fatal("ordinary start report validation accepted replacement evidence")
	}
	if _, err := EncodeManagedPostgresRollbackStartedReport(old, observed); err == nil {
		t.Fatal("encoded replacement evidence under the ordinary report")
	}
	bad := observed
	bad.OriginalStartedAt = old.Deadline
	if ValidateManagedPostgresRollbackStartedRecoveryObservation(old, opened, grant, bad) == nil {
		t.Fatal("readback credited a physical start outside the original deadline")
	}
	bad = observed
	bad.Candidate.Storage.Inode++
	if ValidateManagedPostgresRollbackStartedRecoveryObservation(old, opened, grant, bad) == nil {
		t.Fatal("readback credited a changed fenced candidate")
	}
	if !ValidManagedPostgresRollbackStartedRecordTime(old, observed, recovery.ExpiresAt) ||
		ValidManagedPostgresRollbackStartedRecordTime(old, observed, recovery.ExpiresAt.Add(time.Nanosecond)) {
		t.Fatal("recovery receipt escaped its separate deadline")
	}
	report, err := EncodeManagedPostgresRollbackStartedRecoveryReport(old, observed)
	if err != nil {
		t.Fatal(err)
	}
	_, roundTrip, err := OpenManagedPostgresRollbackStartedRecoveryReport(report, actor)
	if err != nil || roundTrip != observed {
		t.Fatalf("start recovery report lost the exact observation: %v", err)
	}
	proof, revised := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)}, int64(41)
	cp3 := cp2
	cp3.ReadRevision, cp3.CheckpointRevision, cp3.StartedRevision = revised, revised, revised
	cp3.StartedProof, cp3.Started = proof, &observed
	nextAt := observed.ObservedAt.Add(time.Second)
	switchLease := ManagedPostgresRollbackSwitchTakeoverScope{AnchorRevision: revised, AnchorAt: observed.ObservedAt,
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:      actor,
			Revision:   revised + 1,
			AdmittedAt: nextAt,
			ExpiresAt:  nextAt.Add(time.Minute),
		}}
	next, err := EncodeManagedPostgresRollbackSwitchTakeoverDelivery(old, cp3, switchLease, artifact)
	if err != nil {
		t.Fatalf("late completed Start did not reopen under a separate switch takeover: %v", err)
	}
	ack, err := EncodeManagedPostgresRollbackStartedRecoveryAck(report, revised, proof, next)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := OpenManagedPostgresRollbackStartedRecoveryAck(ack, report)
	if err != nil || receipt.Revision != revised || receipt.Proof != proof || ack.GetSwitchTakeover() == nil {
		t.Fatalf("ack lost exact Start receipt or separately bounded switch lease: %v", err)
	}
	wrong := proto.CloneOf(ack)
	wrong.SwitchTakeover.Scope.Original.StartedRevision++
	if _, err := OpenManagedPostgresRollbackStartedRecoveryAck(wrong, report); err == nil {
		t.Fatal("ack accepted a switch takeover for another checkpoint")
	}
	ClearManagedPostgresRollbackStartedRecoveryAck(ack)
	ClearManagedPostgresRollbackSwitchTakeoverDelivery(next)
	ClearManagedPostgresRollbackStartedRecoveryDelivery(delivery)
	if ack.GetSwitchTakeover() != nil || !bytes.Equal(grant.OriginalArtifact, make([]byte, len(artifact))) {
		t.Fatal("start recovery retained sealed artifact bytes after cleanup")
	}
}
