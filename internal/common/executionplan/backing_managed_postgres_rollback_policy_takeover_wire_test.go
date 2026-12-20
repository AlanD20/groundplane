package executionplan

import (
	"bytes"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackPolicyTakeoverWireBindsFreshAndHistoricalDispatch(t *testing.T) {
	t.Parallel()
	attempt, snapshot, artifact := managedPostgresRollbackServingFixture(t)
	switched, actor := snapshot.Switched, attempt.Executor
	actor.Generation++
	issued := attempt.Deadline.Add(time.Second)
	scope := ManagedPostgresRollbackPolicyTakeoverScope{
		AnchorRevision: snapshot.SwitchRevision,
		AnchorAt:       switched.ObservedAt,
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:      actor,
			Revision:   45,
			AdmittedAt: issued,
			ExpiresAt:  issued.Add(time.Minute),
		},
	}
	before := ManagedPostgresRollbackServingReadback{
		OriginalContainerID: switched.OriginalContainerID, OriginalStartedAt: switched.OriginalStartedAt,
		OriginalEndpointID: switched.OriginalEndpointID, ServerVersion: "16.13", PostmasterStartedAt: switched.OriginalStartedAt,
		StableAlias: backingendpoint.New(
			snapshot.Original.ServiceID,
		), Route: switched.Route, ConfigSHA256: switched.ConfigSHA256,
		Policy: backingchange.RestartPolicy{Name: "no"}, ObservedAt: issued.Add(time.Second),
	}
	delivery, err := EncodeManagedPostgresRollbackPolicyTakeoverDelivery(attempt, snapshot, scope, artifact)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearManagedPostgresRollbackPolicyTakeoverDelivery(delivery)
	old, opened, lease, retained, err := OpenManagedPostgresRollbackPolicyTakeoverDelivery(delivery, actor)
	if err != nil || !workexecution.SameAssignment(old, attempt) || opened.SwitchProof != snapshot.SwitchProof ||
		lease != scope ||
		!bytes.Equal(retained, artifact) {
		t.Fatalf("read-only takeover did not reopen its exact old attempt and artifact: %v", err)
	}
	tampered := proto.CloneOf(delivery)
	tampered.OriginalArtifact[0] ^= 1
	if _, _, _, _, err := OpenManagedPostgresRollbackPolicyTakeoverDelivery(tampered, actor); err == nil {
		t.Fatal("takeover accepted a substituted artifact")
	}
	request, err := EncodeManagedPostgresRollbackPolicyTakeoverRequest(old, opened, lease, before)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := OpenManagedPostgresRollbackPolicyTakeoverRequest(request, attempt.Executor); err == nil {
		t.Fatal("old Agent impersonated replacement")
	}
	_, claim, observed, err := OpenManagedPostgresRollbackPolicyTakeoverRequest(request, actor)
	if err != nil || claim != scope || observed != before {
		t.Fatalf("replacement proof changed on reopen: %v", err)
	}
	effect, err := ManagedPostgresRollbackServingEffect(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	dispatchRevision := scope.Recovery.Revision + 1
	admission := ManagedPostgresRollbackServingAdmission{
		Effect:           effect,
		Revision:         scope.Recovery.Revision,
		DispatchRevision: dispatchRevision,
		AdmittedAt:       scope.Recovery.AdmittedAt,
		Before:           &before,
		Replay:           true,
		OriginalArtifact: artifact,
		Takeover:         &scope,
	}
	if _, err := EncodeManagedPostgresRollbackServingGrant(request.GetScope().GetOriginal(), snapshot, admission); err == nil {
		t.Fatal("ordinary serving grant let a historical takeover through")
	}
	recovery := scope.Recovery
	recovery.Revision, recovery.AdmittedAt = dispatchRevision+1, before.ObservedAt.Add(time.Second)
	next, err := EncodeManagedPostgresRollbackServingRecoveryDelivery(attempt, snapshot, admission, recovery)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearManagedPostgresRollbackServingRecoveryDelivery(next)
	for _, fresh := range []bool{false, true} {
		ack, err := EncodeManagedPostgresRollbackPolicyTakeoverAck(request, dispatchRevision, fresh, next)
		if err != nil {
			t.Fatal(err)
		}
		revision, authorized, err := OpenManagedPostgresRollbackPolicyTakeoverAck(ack, request)
		if err != nil || revision != dispatchRevision || authorized != fresh {
			t.Fatalf("takeover changed committed dispatch permission: %v", err)
		}
		bad := proto.CloneOf(ack)
		bad.ServingRecovery.Grant.Takeover.AnchorAtUnixNano++
		if _, _, err := OpenManagedPostgresRollbackPolicyTakeoverAck(bad, request); err == nil {
			t.Fatal("ack accepted another takeover lease")
		}
		ClearManagedPostgresRollbackPolicyTakeoverAck(ack)
		if ack.GetServingRecovery() != nil {
			t.Fatal("ack failed to clear nested retained artifact")
		}
	}
	after := before
	after.Policy, after.ObservedAt = snapshot.Original.Primary.RestartPolicy, recovery.AdmittedAt.Add(time.Second)
	observation := ManagedPostgresRollbackServingObservation{
		Recovery:         recovery,
		GrantRevision:    admission.Revision,
		DispatchRevision: admission.DispatchRevision,
		SwitchRevision:   snapshot.SwitchRevision,
		SwitchProof:      snapshot.SwitchProof,
		Readback:         after,
	}
	if err := ValidateManagedPostgresRollbackServingRecoveryObservation(attempt, snapshot, admission, observation); err != nil {
		t.Fatal(err)
	}
}
