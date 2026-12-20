package executionplan

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackSwitchRecoveryReopensLateCheckpointAndPolicyTakeover(t *testing.T) {
	t.Parallel()
	attempt, cp4, artifact := managedPostgresRollbackServingFixture(t)
	cp3, observed := cp4, *cp4.Switched
	cp3.Switched, cp3.SwitchRevision, cp3.SwitchProof = nil, 0, workexecution.Input{}
	cp3.CheckpointRevision = cp3.StartedRevision
	effect, err := ManagedPostgresRollbackSwitchEffect(cp3)
	if err != nil {
		t.Fatal(err)
	}
	admission := ManagedPostgresRollbackSwitchAdmission{Effect: effect, Revision: observed.GrantRevision,
		DispatchRevision: observed.DispatchRevision, AdmittedAt: cp3.Started.ObservedAt, Replay: true, OriginalArtifact: artifact}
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
	delivery, err := EncodeManagedPostgresRollbackSwitchRecoveryDelivery(attempt, cp3, admission, recovery)
	if err != nil {
		t.Fatal(err)
	}
	old, opened, grant, lease, err := OpenManagedPostgresRollbackSwitchRecoveryDelivery(delivery, actor)
	if err != nil || !workexecution.SameAssignment(old, attempt) || opened.StartedProof != cp3.StartedProof ||
		lease != recovery || !grant.Replay || grant.DispatchRevision != observed.DispatchRevision || !bytes.Equal(grant.OriginalArtifact, artifact) {
		t.Fatalf("recovered reverse switch lost exact assignment, dispatch or artifact: %v", err)
	}
	foreign := actor
	foreign.HostID = ids.New(ids.KindHost)
	if _, _, _, _, err := OpenManagedPostgresRollbackSwitchRecoveryDelivery(delivery, foreign); err == nil {
		t.Fatal("foreign Agent reopened the original route readback")
	}
	unused := proto.CloneOf(delivery)
	unused.Grant.DispatchRevision, unused.Grant.Replay = 0, false
	if _, _, _, _, err := OpenManagedPostgresRollbackSwitchRecoveryDelivery(unused, actor); err == nil {
		t.Fatal("recovery reopened an unused route switch")
	}
	if err := ValidateManagedPostgresRollbackSwitchRecoveryObservation(old, opened, grant, observed); err != nil {
		t.Fatal(err)
	}
	if ValidateManagedPostgresRollbackSwitchObservation(old, opened, grant, observed) == nil {
		t.Fatal("ordinary switch operation accepted replacement evidence")
	}
	if _, err := EncodeManagedPostgresRollbackSwitchReport(old, observed); err == nil {
		t.Fatal("encoded recovery on the ordinary switch report")
	}
	if !ValidManagedPostgresRollbackSwitchRecordTime(old, observed, recovery.ExpiresAt) ||
		ValidManagedPostgresRollbackSwitchRecordTime(old, observed, recovery.ExpiresAt.Add(time.Nanosecond)) {
		t.Fatal("recovery settlement did not enforce the lease deadline")
	}
	substituted := observed
	substituted.Route.SavedGeneration++
	if ValidateManagedPostgresRollbackSwitchRecoveryObservation(old, opened, grant, substituted) == nil {
		t.Fatal("recovery credited a route that would regress on restart")
	}
	report, err := EncodeManagedPostgresRollbackSwitchRecoveryReport(old, observed)
	if err != nil {
		t.Fatal(err)
	}
	_, roundTrip, err := OpenManagedPostgresRollbackSwitchRecoveryReport(report, actor)
	if err != nil || roundTrip != observed {
		t.Fatalf("switch recovery report lost the exact observation: %v", err)
	}
	proof, revised := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)}, int64(41)
	cp4.ReadRevision, cp4.CheckpointRevision, cp4.SwitchRevision = revised, revised, revised
	cp4.SwitchProof, cp4.Switched = proof, &observed
	if _, err := EncodeManagedPostgresRollbackAssignment(old, cp4); err != nil {
		t.Fatalf("could not reopen checkpoint 4 after the old deadline: %v", err)
	}
	nextAt := observed.ObservedAt.Add(time.Second)
	policyLease := ManagedPostgresRollbackPolicyTakeoverScope{AnchorRevision: revised, AnchorAt: observed.ObservedAt,
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:      actor,
			Revision:   revised + 1,
			AdmittedAt: nextAt,
			ExpiresAt:  nextAt.Add(time.Minute),
		}}
	policyBefore := ManagedPostgresRollbackServingReadback{OriginalContainerID: observed.OriginalContainerID,
		OriginalStartedAt: observed.OriginalStartedAt, OriginalEndpointID: observed.OriginalEndpointID,
		ServerVersion: "16.13", PostmasterStartedAt: observed.OriginalStartedAt, StableAlias: backingendpoint.New(cp4.Original.ServiceID),
		Route: observed.Route, ConfigSHA256: observed.ConfigSHA256, Policy: backingchange.RestartPolicy{Name: "no"}, ObservedAt: nextAt}
	next, err := EncodeManagedPostgresRollbackPolicyTakeoverDelivery(old, cp4, policyLease, artifact)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeManagedPostgresRollbackPolicyTakeoverRequest(old, cp4, policyLease, policyBefore); err != nil {
		t.Fatalf("late completed switch did not allow a separate policy takeover readback: %v", err)
	}
	ack, err := EncodeManagedPostgresRollbackSwitchRecoveryAck(report, revised, proof, next)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := OpenManagedPostgresRollbackSwitchRecoveryAck(ack, report)
	if err != nil || receipt.Revision != revised || receipt.Proof != proof || ack.GetPolicyTakeover() == nil {
		t.Fatalf("ack lost the exact switch receipt or separately bounded policy lease: %v", err)
	}
	wrong := proto.CloneOf(ack)
	wrong.PolicyTakeover.Scope.Original.SwitchRevision++
	if _, err := OpenManagedPostgresRollbackSwitchRecoveryAck(wrong, report); err == nil {
		t.Fatal("ack accepted a policy handoff from another checkpoint")
	}
	ClearManagedPostgresRollbackSwitchRecoveryAck(ack)
	ClearManagedPostgresRollbackPolicyTakeoverDelivery(next)
	ClearManagedPostgresRollbackSwitchRecoveryDelivery(delivery)
	if ack.GetPolicyTakeover() != nil || !bytes.Equal(grant.OriginalArtifact, make([]byte, len(artifact))) {
		t.Fatal("switch recovery retained sealed artifact bytes after cleanup")
	}
}
