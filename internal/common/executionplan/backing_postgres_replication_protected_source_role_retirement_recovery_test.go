package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyPostgresReplicationProtectedSourceRoleRetirementRecoveryWire(
	t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	prior backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
) {
	t.Helper()
	t.Run("protected source role retry", func(t *testing.T) {
		sql := scope.ProtectedSourceRecovery.SQLRecovery
		originalReload := sql.Reload
		reload, role := *originalReload, *originalReload.RoleRetirement
		reload.RoleRetirement, sql.Reload = &role, &reload
		defer func() { sql.Reload = originalReload }()

		evidence := func(pair string) workexecution.Input {
			return workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat(pair, 32)}
		}
		role.Reloaded.Observation.RoleOID = 42
		role.Reloaded.Observation.RoleMarked = true
		role.Reloaded.Observation.RoleRestricted = true
		reload.Observation.RoleOID = 42
		reload.Observation.RoleMarked = true
		reload.Observation.RoleRestricted = true
		role.ReloadGrant.Observation = reload.Observation
		prior.Reloaded, prior.Replay = role.Reloaded, true
		role.Recovery = &PostgresReplicationProtectedSourceRoleRetirementRecovery{
			PriorGrant: prior, PriorEvidence: evidence("12"),
		}
		delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := EncodePostgresReplicationProtectedSourceRoleRetirementRequest(delivery.Scope, nil); err == nil {
			t.Fatal("recovery reopened initial role retirement")
		}
		if _, err := EncodePostgresReplicationProtectedSourceTLSRetirementRequest(delivery.Scope, nil); err == nil {
			t.Fatal("recovery opened TLS retirement while the role was held")
		}
		if _, err := EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(delivery.Scope, nil, nil); err == nil {
			t.Fatal("retry accepted without a recorded role observation")
		}

		observed := backingchange.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation{
			GrantRevision: prior.Revision, Observation: prior.Reloaded.Observation,
		}
		observed.Observation.ObservedAt = prior.ExpiresAt.Add(time.Second)
		foreign := observed
		foreign.Observation.RoleMarked = false
		if _, err := EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(delivery.Scope, &foreign, nil); err == nil {
			t.Fatal("retry accepted an unmarked role")
		}
		request, err := EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(
			delivery.Scope,
			&observed,
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		observedResult := PostgresReplicationBridgeRetirementResult{
			ProtectedSourceRoleRetirementRecoveryObservation: &observed, Revision: prior.Revision + 1, Evidence: evidence("34"),
		}
		ack, err := EncodePostgresReplicationBridgeRetirementReply(request, observedResult)
		if err != nil {
			t.Fatal(err)
		}
		opened, err := OpenPostgresReplicationBridgeRetirementReply(ack, request, scope.Replacement)
		if err != nil || opened.ProtectedSourceRoleRetirementRecoveryObservation == nil ||
			*opened.ProtectedSourceRoleRetirementRecoveryObservation != observed || opened.Evidence != observedResult.Evidence {
			t.Fatalf("observation acknowledgment lost the exact role or evidence: %+v, %v", opened, err)
		}

		retired := backingchange.PostgresReplicationProtectedSourceRoleRetired{
			GrantRevision: prior.Revision, Actor: scope.Replacement, PriorRoleOID: observed.Observation.RoleOID,
			Observation: observed.Observation,
		}
		retired.Observation.RoleOID = 0
		retired.Observation.RoleMarked, retired.Observation.RoleRestricted = false, false
		completed, err := EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(
			delivery.Scope,
			nil,
			&retired,
		)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := EncodePostgresReplicationBridgeRetirementReply(completed, PostgresReplicationBridgeRetirementResult{
			ProtectedSourceRoleRetired: &retired, Revision: prior.Revision + 1, Evidence: evidence("56"),
		}); err != nil {
			t.Fatalf("absence after the expired prior grant could not settle: %v", err)
		}

		role.Recovery.Observation = &observed
		role.Recovery.ObservationRevision = observedResult.Revision
		role.Recovery.ObservationEvidence = observedResult.Evidence
		delivery, err = EncodePostgresReplicationBridgeRetirementDelivery(scope)
		if err != nil {
			t.Fatal(err)
		}
		request, err = EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(delivery.Scope, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		grant := prior
		grant.Replay = false
		grant.Revision = observedResult.Revision + 1
		grant.AdmittedAt = observed.Observation.ObservedAt.Add(time.Second)
		grant.ExpiresAt = grant.AdmittedAt.Add(time.Second)
		grant.RecoveryObservation, grant.RecoveryRevision, grant.RecoveryEvidence = observed, observedResult.Revision, observedResult.Evidence
		grantResult := PostgresReplicationBridgeRetirementResult{
			ProtectedSourceRoleRetirementGrant: &grant, Revision: grant.Revision, Evidence: evidence("78"),
		}
		ack, err = EncodePostgresReplicationBridgeRetirementReply(request, grantResult)
		if err != nil {
			t.Fatal(err)
		}
		opened, err = OpenPostgresReplicationBridgeRetirementReply(ack, request, scope.Replacement)
		if err != nil || opened.ProtectedSourceRoleRetirementGrant == nil ||
			*opened.ProtectedSourceRoleRetirementGrant != grant ||
			opened.Evidence != grantResult.Evidence ||
			opened.Revision != grant.Revision {
			t.Fatalf("retry acknowledgment changed the grant proof: %+v, %v", opened, err)
		}
		for _, change := range []func(*backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant){
			func(bad *backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant) {
				bad.RecoveryEvidence = evidence("90")
			},
			func(bad *backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant) {
				bad.RecoveryRevision--
			},
			func(bad *backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant) {
				bad.RecoveryObservation.GrantRevision--
			},
		} {
			bad, result := grant, grantResult
			change(&bad)
			result.ProtectedSourceRoleRetirementGrant = &bad
			if _, err := EncodePostgresReplicationBridgeRetirementReply(request, result); err == nil {
				t.Fatal("retry accepted a substituted observation proof")
			}
		}
		if _, err := EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(delivery.Scope, nil, &retired); err == nil {
			t.Fatal("completion after retry reused the prior grant")
		}
		retired.GrantRevision = grant.Revision
		retired.Observation.ObservedAt = grant.AdmittedAt
		if _, err := EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(delivery.Scope, nil, &retired); err != nil {
			t.Fatalf("valid role absence after a retry was rejected: %v", err)
		}
	})
}
