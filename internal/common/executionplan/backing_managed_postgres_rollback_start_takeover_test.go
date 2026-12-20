package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackStartTakeoverReopensLatePhysicalStartThroughPolicy(t *testing.T) {
	t.Parallel()
	attempt, cp2, artifact := managedPostgresRollbackServingFixture(t)
	started, switched := *cp2.Started, *cp2.Switched
	cp2.Switched, cp2.SwitchRevision, cp2.SwitchProof = nil, 0, workexecution.Input{}
	cp2.Started, cp2.StartedRevision, cp2.StartedProof = nil, 0, workexecution.Input{}
	cp2.CheckpointRevision = cp2.OriginalVerificationRevision
	effect, err := ManagedPostgresRollbackEnableEffect(cp2)
	if err != nil {
		t.Fatal(err)
	}
	actor := attempt.Executor
	actor.Generation++
	issued := attempt.Deadline.Add(time.Second)
	scope := ManagedPostgresRollbackStartTakeoverScope{AnchorRevision: cp2.OriginalVerificationRevision,
		AnchorAt: cp2.OriginalVerified.ObservedAt, Recovery: ManagedPostgresRollbackServingRecovery{
			Actor: actor, Revision: 40, AdmittedAt: issued, ExpiresAt: issued.Add(time.Minute),
		}}
	delivery, err := EncodeManagedPostgresRollbackStartTakeoverDelivery(attempt, cp2, scope, artifact)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearManagedPostgresRollbackStartTakeoverDelivery(delivery)
	_, opened, reopenedScope, _, err := OpenManagedPostgresRollbackStartTakeoverDelivery(delivery, actor)
	if err != nil || opened.OriginalVerificationProof != cp2.OriginalVerificationProof || reopenedScope != scope {
		t.Fatalf("lost exact verification receipt or replacement lease: %v", err)
	}
	request, err := EncodeManagedPostgresRollbackStartTakeoverRequest(attempt, cp2, scope)
	if err != nil {
		t.Fatal(err)
	}
	wrong := proto.CloneOf(request)
	wrong.Scope.AnchorRevision++
	if _, _, err := OpenManagedPostgresRollbackStartTakeoverRequest(wrong, actor); err == nil {
		t.Fatal("accepted a non-checkpoint anchor as Start authority")
	}
	grant := ManagedPostgresRollbackEnableAdmission{Effect: effect, Revision: scope.Recovery.Revision + 1,
		AdmittedAt: issued.Add(time.Second), Replay: true, OriginalArtifact: artifact, Takeover: &scope}
	if _, err := EncodeManagedPostgresRollbackEnableGrant(request.GetScope().GetOriginal(), cp2, grant); err == nil {
		t.Fatal("ordinary EnableGrant exposed late takeover authority")
	}
	started.OriginalStartedAt, started.GrantAdmittedAt = grant.AdmittedAt.Add(time.Second), grant.AdmittedAt
	started.GrantRevision, started.Takeover = grant.Revision, scope
	started.ObservedAt = grant.AdmittedAt.Add(2 * time.Second)
	started.Recovery = ManagedPostgresRollbackServingRecovery{Actor: actor, Revision: grant.Revision + 1,
		AdmittedAt: started.OriginalStartedAt, ExpiresAt: started.ObservedAt.Add(time.Minute)}
	next, err := EncodeManagedPostgresRollbackStartedRecoveryDelivery(attempt, cp2, grant, started.Recovery)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearManagedPostgresRollbackStartedRecoveryDelivery(next)
	for _, fresh := range []bool{false, true} {
		ack, err := EncodeManagedPostgresRollbackStartTakeoverAck(request, grant.Revision, fresh, next)
		if err != nil {
			t.Fatal(err)
		}
		revision, authorized, err := OpenManagedPostgresRollbackStartTakeoverAck(ack, request)
		if err != nil || revision != grant.Revision || authorized != fresh {
			t.Fatalf("start takeover changed committed grant permission: %v", err)
		}
		ClearManagedPostgresRollbackStartTakeoverAck(ack)
	}
	if err := ValidateManagedPostgresRollbackStartedRecoveryObservation(attempt, cp2, grant, started); err != nil {
		t.Fatal(err)
	}
	bad := started
	bad.OriginalStartedAt, bad.ObservedAt = scope.Recovery.ExpiresAt, scope.Recovery.ExpiresAt
	if ValidateManagedPostgresRollbackStartedRecoveryObservation(attempt, cp2, grant, bad) == nil {
		t.Fatal("readback credited Start at expired takeover boundary")
	}
	bad = started
	bad.GrantAdmittedAt = grant.AdmittedAt.Add(-time.Nanosecond)
	if ValidateManagedPostgresRollbackStartedRecoveryObservation(attempt, cp2, grant, bad) == nil {
		t.Fatal("readback credited a substituted actual admission instant")
	}
	report, err := EncodeManagedPostgresRollbackStartedRecoveryReport(attempt, started)
	if err != nil {
		t.Fatal(err)
	}
	_, read, err := OpenManagedPostgresRollbackStartedRecoveryReport(report, actor)
	if err != nil || read != started {
		t.Fatalf("late Start readback lost exact historical grant: %v", err)
	}
	cp3 := cp2
	cp3.Started, cp3.StartedRevision, cp3.StartedProof = &started, started.Recovery.Revision+1,
		workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)}
	cp3.CheckpointRevision, cp3.ReadRevision = cp3.StartedRevision, cp3.StartedRevision
	switchAt := started.ObservedAt.Add(time.Second)
	switchLease := ManagedPostgresRollbackSwitchTakeoverScope{
		AnchorRevision: cp3.StartedRevision,
		AnchorAt:       started.ObservedAt,
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:      actor,
			Revision:   cp3.StartedRevision + 1,
			AdmittedAt: switchAt,
			ExpiresAt:  switchAt.Add(time.Minute),
		},
	}
	if _, err := EncodeManagedPostgresRollbackSwitchTakeoverDelivery(attempt, cp3, switchLease, artifact); err != nil {
		t.Fatalf("late Start did not reopen for independently authorized switch: %v", err)
	}
	switchEffect, err := ManagedPostgresRollbackSwitchEffect(cp3)
	if err != nil {
		t.Fatal(err)
	}
	switchGrant := ManagedPostgresRollbackSwitchAdmission{Effect: switchEffect, Revision: switchLease.Recovery.Revision,
		DispatchRevision: switchLease.Recovery.Revision + 1, AdmittedAt: switchAt, Replay: true, Takeover: &switchLease}
	switched.GrantRevision, switched.DispatchRevision = switchGrant.Revision, switchGrant.DispatchRevision
	switched.StartedRevision, switched.StartedProof, switched.OriginalStartedAt = cp3.StartedRevision, cp3.StartedProof, started.OriginalStartedAt
	switched.ObservedAt = switchAt.Add(2 * time.Second)
	switched.Recovery = ManagedPostgresRollbackServingRecovery{Actor: actor, Revision: switchGrant.DispatchRevision + 1,
		AdmittedAt: switched.ObservedAt, ExpiresAt: switched.ObservedAt.Add(time.Minute)}
	if err := ValidateManagedPostgresRollbackSwitchRecoveryObservation(attempt, cp3, switchGrant, switched); err != nil {
		t.Fatalf("switch recovery could not match the reviewed late process: %v", err)
	}
	cp4 := cp3
	cp4.Switched, cp4.SwitchRevision, cp4.SwitchProof = &switched, switched.Recovery.Revision+1,
		workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("b", 64)}
	cp4.CheckpointRevision, cp4.ReadRevision = cp4.SwitchRevision, cp4.SwitchRevision
	policyAt := switched.ObservedAt.Add(time.Second)
	policyLease := ManagedPostgresRollbackPolicyTakeoverScope{
		AnchorRevision: cp4.SwitchRevision,
		AnchorAt:       switched.ObservedAt,
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:      actor,
			Revision:   cp4.SwitchRevision + 1,
			AdmittedAt: policyAt,
			ExpiresAt:  policyAt.Add(time.Minute),
		},
	}
	policyBefore := ManagedPostgresRollbackServingReadback{
		OriginalContainerID: switched.OriginalContainerID,
		OriginalStartedAt:   switched.OriginalStartedAt,
		OriginalEndpointID:  switched.OriginalEndpointID,
		ServerVersion:       "16.13",
		PostmasterStartedAt: switched.OriginalStartedAt,
		StableAlias: backingendpoint.New(
			cp4.Original.ServiceID,
		),
		Route:        switched.Route,
		ConfigSHA256: switched.ConfigSHA256,
		Policy:       backingchange.RestartPolicy{Name: "no"},
		ObservedAt:   policyAt,
	}
	if _, err := EncodeManagedPostgresRollbackPolicyTakeoverRequest(attempt, cp4, policyLease, policyBefore); err != nil {
		t.Fatalf("policy takeover lost the reviewed late physical Start: %v", err)
	}
}
