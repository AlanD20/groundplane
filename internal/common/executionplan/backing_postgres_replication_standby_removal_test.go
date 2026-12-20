package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func verifyPostgresReplicationStandbyRemovalWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	stopped backingchange.PostgresReplicationStandbyStopped,
) {
	t.Helper()
	t.Run("removed standby retains access volume", func(t *testing.T) {
		protected := *scope.ProtectedSourceRecovery
		standby := *protected.Standby
		protected.Standby, scope.ProtectedSourceRecovery = &standby, &protected
		proof := func(pair string) workexecution.Input {
			return workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat(pair, 32)}
		}
		standby.Removal = &PostgresReplicationStandbyRemoval{
			Observation: stopped.Observation, Revision: stopped.GrantRevision + 1, Evidence: proof("d5"),
		}
		if _, err := EncodePostgresReplicationBridgeRetirementDelivery(scope); err == nil {
			t.Fatal("remove opened while stop authority was still selected")
		}
		running := standby.Stop.Observation
		standby.Stop, standby.Removal.Observation = nil, running
		if _, err := EncodePostgresReplicationBridgeRetirementDelivery(scope); err == nil {
			t.Fatal("running standby allowed removal")
		}
		standby.Removal.Observation = stopped.Observation
		delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := EncodePostgresReplicationStandbyStopRequest(delivery.Scope, nil); err == nil {
			t.Fatal("removal reopened stop")
		}
		if _, err := EncodePostgresReplicationStandbyRecoveryRequest(delivery.Scope, running); err == nil {
			t.Fatal("removal reopened lifecycle observation")
		}
		request, err := EncodePostgresReplicationStandbyRemovalRequest(delivery.Scope, nil)
		if err != nil {
			t.Fatal(err)
		}
		now := stopped.Observation.ObservedAt
		grant := backingchange.PostgresReplicationStandbyRemovalGrant{
			Observation: stopped.Observation, CustodyRevision: standby.Removal.Revision, Actor: scope.Replacement,
			Revision: standby.Removal.Revision + 1, AdmittedAt: now, ExpiresAt: now.Add(time.Second),
		}
		result := PostgresReplicationBridgeRetirementResult{
			StandbyRemovalGrant: &grant, Revision: grant.Revision, Evidence: proof("d6"),
		}
		reply, err := EncodePostgresReplicationBridgeRetirementReply(request, result)
		if err != nil {
			t.Fatal(err)
		}
		opened, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement)
		if err != nil || opened.StandbyRemovalGrant == nil ||
			!opened.StandbyRemovalGrant.Observation.Equal(grant.Observation) ||
			opened.Evidence != result.Evidence {
			t.Fatalf("standby removal grant changed: %+v, %v", opened, err)
		}
		foreign := grant
		code := *grant.Observation.ExitCode + 1
		foreign.Observation.ExitCode = &code
		result.StandbyRemovalGrant = &foreign
		if _, err := EncodePostgresReplicationBridgeRetirementReply(request, result); err == nil {
			t.Fatal("standby removal grant accepted a substituted exit code")
		}
		retired := backingchange.PostgresReplicationStandbyRemoved{
			GrantRevision: grant.Revision,
			Actor:         scope.Replacement,
			Observation: backingchange.PostgresReplicationStandbyRecoveryObservation{
				CreateRevision: running.CreateRevision, CreatedRevision: running.CreatedRevision, LaunchRevision: running.LaunchRevision,
				State: backingchange.PostgresReplicationStandbyAbsent, AccessVolumePresent: true, ObservedAt: now.Add(time.Second),
			},
		}
		changed := retired
		changed.Observation.AccessVolumePresent = false
		if _, err := EncodePostgresReplicationStandbyRemovalRequest(delivery.Scope, &changed); err == nil {
			t.Fatal("candidate removal could dispose of the separate access volume")
		}
		report, err := EncodePostgresReplicationStandbyRemovalRequest(delivery.Scope, &retired)
		if err != nil {
			t.Fatal(err)
		}
		ack, err := EncodePostgresReplicationBridgeRetirementReply(report, PostgresReplicationBridgeRetirementResult{
			StandbyRemoved: &retired, Revision: grant.Revision + 1, Evidence: proof("d7"),
		})
		if err != nil {
			t.Fatal(err)
		}
		opened, err = OpenPostgresReplicationBridgeRetirementReply(ack, report, scope.Replacement)
		if err != nil || opened.StandbyRemoved == nil || !opened.StandbyRemoved.Observation.Equal(retired.Observation) {
			t.Fatalf("standby removal receipt changed: %+v, %v", opened, err)
		}
		extraAuthority := proto.CloneOf(ack)
		extraAuthority.StandbyRemovalGrant = reply.StandbyRemovalGrant
		if _, err := OpenPostgresReplicationBridgeRetirementReply(extraAuthority, report, scope.Replacement); err == nil {
			t.Fatal("standby removal receipt conveyed a mutation grant")
		}
		verifyPostgresReplicationStandbyRemovalRetryWire(t, scope, grant, proof("d6"), proof("d8"))
		verifyPostgresReplicationStandbyAccessRetryWire(t, scope, grant, retired, proof)
	})
}
