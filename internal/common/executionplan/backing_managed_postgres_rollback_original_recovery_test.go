package executionplan

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackOriginalRecoveryReopensLateVerificationForStartTakeover(t *testing.T) {
	t.Parallel()
	attempt, cp1, artifact := managedPostgresRollbackServingFixture(t)
	observed := *cp1.OriginalVerified
	cp1.Switched, cp1.SwitchRevision, cp1.SwitchProof = nil, 0, workexecution.Input{}
	cp1.Started, cp1.StartedRevision, cp1.StartedProof = nil, 0, workexecution.Input{}
	cp1.OriginalVerified, cp1.OriginalVerificationRevision, cp1.OriginalVerificationProof = nil, 0, workexecution.Input{}
	cp1.CheckpointRevision = cp1.FenceRevision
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
	delivery, err := EncodeManagedPostgresRollbackOriginalRecoveryDelivery(attempt, cp1, recovery, artifact)
	if err != nil {
		t.Fatal(err)
	}
	old, opened, lease, retained, err := OpenManagedPostgresRollbackOriginalRecoveryDelivery(delivery, actor)
	if err != nil || !workexecution.SameAssignment(old, attempt) || opened.FenceProof != cp1.FenceProof ||
		lease != recovery || !bytes.Equal(retained, artifact) {
		t.Fatalf("recovered verification lost exact original attempt, fence or sealed artifact: %v", err)
	}
	if _, _, _, _, err := OpenManagedPostgresRollbackOriginalRecoveryDelivery(delivery, attempt.Executor); err == nil {
		t.Fatal("original Agent reopened replacement authority")
	}
	wrong := proto.CloneOf(delivery)
	wrong.OriginalArtifact[0] ^= 1
	if _, _, _, _, err := OpenManagedPostgresRollbackOriginalRecoveryDelivery(wrong, actor); err == nil {
		t.Fatal("recovery reopened altered artifact bytes")
	}
	if err := ValidateManagedPostgresRollbackOriginalRecoveryObservation(old, opened, observed); err != nil {
		t.Fatal(err)
	}
	if ValidateManagedPostgresRollbackOriginalObservation(old, opened, observed) == nil {
		t.Fatal("ordinary verification validation accepted replacement evidence")
	}
	if _, err := EncodeManagedPostgresRollbackOriginalReport(old, observed); err == nil {
		t.Fatal("encoded replacement evidence under the ordinary report")
	}
	bad := observed
	bad.OriginalArtifactSHA256 = strings.Repeat("a", 64)
	if ValidateManagedPostgresRollbackOriginalRecoveryObservation(old, opened, bad) == nil {
		t.Fatal("readback credited a substituted physical original")
	}
	bad = observed
	bad.Route.RestartGeneration++
	if ValidateManagedPostgresRollbackOriginalRecoveryObservation(old, opened, bad) == nil {
		t.Fatal("readback credited a changed route on restart")
	}
	if !ValidManagedPostgresRollbackOriginalRecordTime(old, observed, recovery.ExpiresAt) ||
		ValidManagedPostgresRollbackOriginalRecordTime(old, observed, recovery.ExpiresAt.Add(time.Nanosecond)) {
		t.Fatal("verification receipt escaped its separate deadline")
	}
	report, err := EncodeManagedPostgresRollbackOriginalRecoveryReport(old, observed)
	if err != nil {
		t.Fatal(err)
	}
	_, roundTrip, err := OpenManagedPostgresRollbackOriginalRecoveryReport(report, actor)
	if err != nil || roundTrip != observed {
		t.Fatalf("verification recovery report lost the exact observation: %v", err)
	}
	proof, revised := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)}, int64(41)
	cp2 := cp1
	cp2.ReadRevision, cp2.CheckpointRevision, cp2.OriginalVerificationRevision = revised, revised, revised
	cp2.OriginalVerificationProof, cp2.OriginalVerified = proof, &observed
	nextAt := observed.ObservedAt.Add(time.Second)
	startLease := ManagedPostgresRollbackStartTakeoverScope{AnchorRevision: revised, AnchorAt: observed.ObservedAt,
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:      actor,
			Revision:   revised + 1,
			AdmittedAt: nextAt,
			ExpiresAt:  nextAt.Add(time.Minute),
		}}
	next, err := EncodeManagedPostgresRollbackStartTakeoverDelivery(old, cp2, startLease, artifact)
	if err != nil {
		t.Fatalf("late original verification did not reopen under a separate Start takeover: %v", err)
	}
	ack, err := EncodeManagedPostgresRollbackOriginalRecoveryAck(report, revised, proof, next)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := OpenManagedPostgresRollbackOriginalRecoveryAck(ack, report)
	if err != nil || receipt.Revision != revised || receipt.Proof != proof || ack.GetStartTakeover() == nil {
		t.Fatalf("ack lost exact verification receipt or separately bounded Start lease: %v", err)
	}
	changed := proto.CloneOf(ack)
	changed.StartTakeover.Scope.Original.VerificationRevision++
	if _, err := OpenManagedPostgresRollbackOriginalRecoveryAck(changed, report); err == nil {
		t.Fatal("ack accepted a Start takeover for another checkpoint")
	}
	ClearManagedPostgresRollbackOriginalRecoveryAck(ack)
	ClearManagedPostgresRollbackStartTakeoverDelivery(next)
	ClearManagedPostgresRollbackOriginalRecoveryDelivery(delivery)
	if ack.GetStartTakeover() != nil || !bytes.Equal(retained, make([]byte, len(artifact))) {
		t.Fatal("verification recovery retained the sealed artifact after cleanup")
	}
}
