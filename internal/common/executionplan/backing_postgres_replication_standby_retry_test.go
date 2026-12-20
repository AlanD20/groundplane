package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyPostgresReplicationStandbyStopRetryWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	prior backingchange.PostgresReplicationStandbyStopGrant, evidence workexecution.Input,
) {
	t.Helper()
	prior.Replay = true
	stop := scope.ProtectedSourceRecovery.Standby.Stop
	stop.Retry = &PostgresReplicationStandbyStopRetry{PriorGrant: prior, PriorEvidence: evidence}
	defer func() { stop.Retry = nil }()
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationStandbyStopRequest(delivery.Scope, nil); err == nil {
		t.Fatal("expired stop scope reopened ordinary authorization")
	}
	observed := prior.Observation
	observed.ObservedAt = prior.ExpiresAt.Add(-time.Nanosecond)
	if _, err := EncodePostgresReplicationStandbyStopRetryRequest(delivery.Scope, observed); err == nil {
		t.Fatal("standby stop retry accepted a sample before expiry")
	}
	observed.ObservedAt = prior.ExpiresAt
	request, err := EncodePostgresReplicationStandbyStopRetryRequest(delivery.Scope, observed)
	if err != nil {
		t.Fatal(err)
	}
	grant := prior
	grant.PriorGrantRevision, grant.Revision, grant.Observation, grant.Replay = prior.Revision, prior.Revision+1, observed, false
	grant.AdmittedAt, grant.ExpiresAt = observed.ObservedAt, observed.ObservedAt.Add(time.Second)
	result := PostgresReplicationBridgeRetirementResult{StandbyStopGrant: &grant, Revision: grant.Revision,
		Evidence: workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("3a", 32)}}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(request, result)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement); err != nil {
		t.Fatal(err)
	}
	grant.PriorGrantRevision = 0
	if _, err := EncodePostgresReplicationBridgeRetirementReply(request, result); err == nil {
		t.Fatal("standby stop retry accepted a grant without its predecessor")
	}
}

func verifyPostgresReplicationStandbyRemovalRetryWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	prior backingchange.PostgresReplicationStandbyRemovalGrant, evidence, childEvidence workexecution.Input,
) {
	t.Helper()
	prior.Replay = true
	removal := scope.ProtectedSourceRecovery.Standby.Removal
	removal.Retry = &PostgresReplicationStandbyRemovalRetry{PriorGrant: prior, PriorEvidence: evidence}
	defer func() { removal.Retry = nil }()
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	observed := prior.Observation
	observed.ObservedAt = prior.ExpiresAt
	retry := backingchange.PostgresReplicationStandbyRemovalRetry{
		Actor: scope.Replacement, PriorGrantRevision: prior.Revision, Observation: observed,
	}
	request, err := EncodePostgresReplicationStandbyRemovalRetryRequest(delivery.Scope, retry)
	if err != nil {
		t.Fatal(err)
	}
	grant := prior
	grant.PriorGrantRevision, grant.Revision, grant.Observation, grant.Replay = prior.Revision, prior.Revision+1, observed, false
	grant.AdmittedAt, grant.ExpiresAt = observed.ObservedAt, observed.ObservedAt.Add(time.Second)
	result := PostgresReplicationBridgeRetirementResult{
		StandbyRemovalGrant: &grant, Revision: grant.Revision, Evidence: childEvidence,
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(request, result)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement); err != nil {
		t.Fatal(err)
	}
	retry.Observation.AccessVolumePresent = !observed.AccessVolumePresent
	if _, err := EncodePostgresReplicationStandbyRemovalRetryRequest(delivery.Scope, retry); err == nil {
		t.Fatal("standby removal retry accepted a substituted access volume observation")
	}
}

func verifyPostgresReplicationStandbyAccessRetryWire(
	t *testing.T,
	scope PostgresReplicationBridgeRetirementScope,
	removalGrant backingchange.PostgresReplicationStandbyRemovalGrant,
	removed backingchange.PostgresReplicationStandbyRemoved,
	evidence func(string) workexecution.Input,
) {
	t.Helper()
	removalGrant.Replay = true
	standby := scope.ProtectedSourceRecovery.Standby
	prior := backingchange.PostgresReplicationStandbyAccessRetirementGrant{
		Removed: removed, RemovedRevision: removalGrant.Revision + 1, RemovedEvidence: evidence("d7"),
		Actor: scope.Replacement, Revision: removalGrant.Revision + 2, Replay: true,
		AdmittedAt: removalGrant.ExpiresAt, ExpiresAt: removalGrant.ExpiresAt.Add(time.Second),
	}
	standby.Removal.Access = &PostgresReplicationStandbyAccessRetirement{
		RemovalGrant: removalGrant, RemovalEvidence: evidence("d6"),
		Removed: prior.Removed, RemovedRevision: prior.RemovedRevision, RemovedEvidence: prior.RemovedEvidence,
		Retry: &PostgresReplicationStandbyAccessRetry{PriorGrant: prior, PriorEvidence: evidence("d8")},
	}
	defer func() { standby.Removal.Access = nil }()
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationStandbyAccessRetirementRequest(delivery.Scope, nil); err == nil {
		t.Fatal("expired access cleanup scope reopened ordinary authorization")
	}
	placement := standby.Create.Preflight.Placement
	observed := backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation{
		PreviousGrantRevision: prior.Revision, Actor: scope.Replacement,
		AccessVolume: placement.AccessVolume, AccessStorage: placement.AccessStorage,
		InventorySHA256: strings.Repeat("3b", 32), ObservedAt: prior.ExpiresAt, VolumePresent: true,
	}
	request, err := EncodePostgresReplicationStandbyAccessRetryRequest(delivery.Scope, observed)
	if err != nil {
		t.Fatal(err)
	}
	grant := prior
	grant.Revision, grant.RetryRevision, grant.RetryEvidence, grant.Retry = prior.Revision+1, prior.Revision+1, evidence(
		"d9",
	), &observed
	grant.AdmittedAt, grant.ExpiresAt, grant.Replay = observed.ObservedAt, observed.ObservedAt.Add(time.Second), false
	result := PostgresReplicationBridgeRetirementResult{
		StandbyAccessRetirementGrant: &grant, Revision: grant.Revision, Evidence: grant.RetryEvidence,
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(request, result)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement); err != nil {
		t.Fatal(err)
	}
	grant.RetryEvidence = evidence("da")
	if _, err := EncodePostgresReplicationBridgeRetirementReply(request, result); err == nil {
		t.Fatal("standby access retry accepted an unrelated proof digest")
	}
}
