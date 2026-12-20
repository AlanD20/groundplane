package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyPostgresReplicationProtectedSourceReloadRecoveryWire(
	t *testing.T,
	scope PostgresReplicationBridgeRetirementScope,
	prior backingchange.PostgresReplicationProtectedSourceReloadGrant,
	priorEvidence workexecution.Input,
) {
	t.Helper()
	protected := *scope.ProtectedSourceRecovery
	sql := *protected.SQLRecovery
	reload := *sql.Reload
	scope.ProtectedSourceRecovery, protected.SQLRecovery, sql.Reload = &protected, &sql, &reload
	prior.Replay = true
	recovery := &PostgresReplicationProtectedSourceReloadRecovery{PriorGrant: prior, PriorEvidence: priorEvidence}
	reload.Recovery = recovery
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationProtectedSourceReloadRequest(delivery.Scope, nil); err == nil {
		t.Fatal("expired reload scope reopened the original grant")
	}
	late := backingchange.PostgresReplicationProtectedSourceReloaded{
		GrantRevision: prior.Revision, Actor: scope.Replacement, Observation: prior.Observation, Recovered: true,
	}
	late.Observation.ConfigLoadedAt, late.Observation.ObservedAt = prior.ExpiresAt.Add(
		time.Second,
	), prior.ExpiresAt.Add(
		2*time.Second,
	)
	if _, err := EncodePostgresReplicationProtectedSourceReloadRecoveryRequest(delivery.Scope, nil, &late); err != nil {
		t.Fatalf("late positive readback was rejected: %v", err)
	}
	observed := backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation{
		GrantRevision: prior.Revision, Observation: prior.Observation,
	}
	observed.Observation.ObservedAt = prior.ExpiresAt
	report, err := EncodePostgresReplicationProtectedSourceReloadRecoveryRequest(delivery.Scope, &observed, nil)
	if err != nil {
		t.Fatalf("unchanged baseline observation was rejected: %v", err)
	}
	evidence := func(digit string) workexecution.Input {
		return workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat(digit, 64)}
	}
	observationRevision, observationEvidence := prior.Revision+1, evidence("6")
	ack, err := EncodePostgresReplicationBridgeRetirementReply(report, PostgresReplicationBridgeRetirementResult{
		ProtectedSourceReloadRecoveryObservation: &observed, Revision: observationRevision, Evidence: observationEvidence,
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := OpenPostgresReplicationBridgeRetirementReply(ack, report, scope.Replacement)
	if err != nil || result.ProtectedSourceReloadRecoveryObservation == nil ||
		*result.ProtectedSourceReloadRecoveryObservation != observed {
		t.Fatalf("reload recovery ACK did not preserve the observation: %v", err)
	}
	recovery.Observation, recovery.ObservationRevision, recovery.ObservationEvidence = &observed, observationRevision, observationEvidence
	delivery, err = EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	request, err := EncodePostgresReplicationProtectedSourceReloadRecoveryRequest(delivery.Scope, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	retry := prior
	retry.RetryPredecessorRevision, retry.Replay = prior.Revision, false
	retry.Observation, retry.ObservationRevision, retry.ObservationEvidence = observed.Observation, observationRevision, observationEvidence
	retry.Revision, retry.AdmittedAt, retry.ExpiresAt = observationRevision+1, prior.ExpiresAt, prior.ExpiresAt.Add(
		time.Second,
	)
	reply := PostgresReplicationBridgeRetirementResult{
		ProtectedSourceReloadGrant: &retry, Revision: retry.Revision, Evidence: evidence("2"),
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(request, reply); err != nil {
		t.Fatalf("valid retry grant was rejected: %v", err)
	}
	retry.RetryPredecessorRevision--
	if _, err := EncodePostgresReplicationBridgeRetirementReply(request, reply); err == nil {
		t.Fatal("retry grant accepted a different predecessor")
	}
}
