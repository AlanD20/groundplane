package executionplan

import (
	"bytes"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackSwitchTakeoverWireBindsHistoricalDispatch(t *testing.T) {
	t.Parallel()
	attempt, snapshot, artifact := managedPostgresRollbackServingFixture(t)
	readback := *snapshot.Switched
	snapshot.Switched, snapshot.SwitchRevision, snapshot.SwitchProof = nil, 0, workexecution.Input{}
	snapshot.CheckpointRevision = snapshot.StartedRevision
	effect, err := ManagedPostgresRollbackSwitchEffect(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	actor := attempt.Executor
	actor.Generation++
	issued := attempt.Deadline.Add(time.Second)
	lease := ManagedPostgresRollbackServingRecovery{
		Actor:      actor,
		Revision:   45,
		AdmittedAt: issued,
		ExpiresAt:  issued.Add(time.Minute),
	}
	for _, reservation := range []struct {
		name        string
		anchor      int64
		expectedRev int64
		expectedAt  time.Time
	}{
		{name: "synthetic reservation", anchor: snapshot.StartedRevision, expectedRev: lease.Revision, expectedAt: issued},
		{name: "exact historical reservation", anchor: snapshot.StartedRevision + 1,
			expectedRev: snapshot.StartedRevision + 1, expectedAt: snapshot.Started.ObservedAt},
	} {
		t.Run(reservation.name, func(t *testing.T) {
			scope := ManagedPostgresRollbackSwitchTakeoverScope{
				AnchorRevision: reservation.anchor,
				AnchorAt:       snapshot.Started.ObservedAt,
				Recovery:       lease,
			}
			delivery, err := EncodeManagedPostgresRollbackSwitchTakeoverDelivery(attempt, snapshot, scope, artifact)
			if err != nil {
				t.Fatal(err)
			}
			defer ClearManagedPostgresRollbackSwitchTakeoverDelivery(delivery)
			old, opened, resumed, retained, err := OpenManagedPostgresRollbackSwitchTakeoverDelivery(delivery, actor)
			if err != nil || !workexecution.SameAssignment(old, attempt) ||
				opened.StartedProof != snapshot.StartedProof ||
				resumed != scope ||
				!bytes.Equal(retained, artifact) {
				t.Fatalf("read-only switch takeover did not reopen its exact start and artifact: %v", err)
			}
			wrong := proto.CloneOf(delivery)
			wrong.OriginalArtifact[0] ^= 1
			if _, _, _, _, err := OpenManagedPostgresRollbackSwitchTakeoverDelivery(wrong, actor); err == nil {
				t.Fatal("switch takeover accepted altered artifact bytes")
			}
			request, err := EncodeManagedPostgresRollbackSwitchTakeoverRequest(old, opened, resumed)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := OpenManagedPostgresRollbackSwitchTakeoverRequest(request, attempt.Executor); err == nil {
				t.Fatal("original Agent impersonated replacement switch worker")
			}
			dispatch := lease.Revision + 1
			admission := ManagedPostgresRollbackSwitchAdmission{
				Effect:           effect,
				Revision:         reservation.expectedRev,
				DispatchRevision: dispatch,
				AdmittedAt:       reservation.expectedAt,
				Replay:           true,
				OriginalArtifact: artifact,
				Takeover:         &scope,
			}
			if _, err := EncodeManagedPostgresRollbackSwitchGrant(request.GetScope().GetOriginal(), snapshot, admission); err == nil {
				t.Fatal("ordinary switch grant accepted takeover history")
			}
			nextLease := lease
			nextLease.Revision, nextLease.AdmittedAt = dispatch+1, issued.Add(time.Second)
			next, err := EncodeManagedPostgresRollbackSwitchRecoveryDelivery(attempt, snapshot, admission, nextLease)
			if err != nil {
				t.Fatal(err)
			}
			defer ClearManagedPostgresRollbackSwitchRecoveryDelivery(next)
			if _, err := OpenManagedPostgresRollbackSwitchGrant(next.GetGrant(), request.GetScope().GetOriginal(), snapshot); err == nil {
				t.Fatal("ordinary grant opener accepted takeover history")
			}
			for _, fresh := range []bool{false, true} {
				ack, err := EncodeManagedPostgresRollbackSwitchTakeoverAck(request, dispatch, fresh, next)
				if err != nil {
					t.Fatal(err)
				}
				revision, authorized, err := OpenManagedPostgresRollbackSwitchTakeoverAck(ack, request)
				if err != nil || revision != dispatch || authorized != fresh {
					t.Fatalf("switch takeover changed committed dispatch permission: %v", err)
				}
				bad := proto.CloneOf(ack)
				bad.SwitchRecovery.Grant.Takeover.AdmittedAtUnixNano++
				if _, _, err := OpenManagedPostgresRollbackSwitchTakeoverAck(bad, request); err == nil {
					t.Fatal("ack accepted a substituted historical lease")
				}
				ClearManagedPostgresRollbackSwitchTakeoverAck(ack)
				if ack.GetSwitchRecovery() != nil {
					t.Fatal("switch takeover ACK retained nested artifact bytes")
				}
			}
			observed := readback
			observed.GrantRevision, observed.DispatchRevision, observed.Recovery = admission.Revision, dispatch, nextLease
			observed.ObservedAt = nextLease.AdmittedAt.Add(time.Second)
			if err := ValidateManagedPostgresRollbackSwitchRecoveryObservation(old, opened, admission, observed); err != nil {
				t.Fatal(err)
			}
			admission.AdmittedAt = admission.AdmittedAt.Add(time.Nanosecond)
			if ValidateManagedPostgresRollbackSwitchRecoveryObservation(old, opened, admission, observed) == nil {
				t.Fatal("switch readback accepted a different historical admission instant")
			}
		})
	}
}
