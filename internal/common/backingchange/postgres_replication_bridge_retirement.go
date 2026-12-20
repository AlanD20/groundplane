package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationPrivateBridgeRetirementWindow = 15 * time.Second

// PostgresReplicationPrivateBridgeRetirementPreflight identifies an empty
// private bridge and the original primary's unchanged serving networks.
type PostgresReplicationPrivateBridgeRetirementPreflight struct {
	Scope                  workexecution.Input `json:"scope"`
	NetworkID              string              `json:"network_id"`
	CreatedReceiptRevision int64               `json:"created_receipt_revision"`
	ServingNetworksSHA256  string              `json:"serving_networks_sha256"`
	RestartedAt            time.Time           `json:"restarted_at,omitzero"`
	ServingTopologySHA256  string              `json:"serving_topology_sha256,omitempty"`
	ObservedAt             time.Time           `json:"observed_at"`
}

func (preflight PostgresReplicationPrivateBridgeRetirementPreflight) Validate(
	created PostgresReplicationCreatedPrivateBridge,
	createdRevision int64,
) error {
	if preflight.Scope.Validate() != nil || preflight.Scope != created.Scope ||
		!validFenceDigest(preflight.NetworkID) ||
		preflight.NetworkID != created.NetworkID ||
		!validFenceDigest(preflight.ServingNetworksSHA256) ||
		!preflight.MatchesServingNetworks(created) ||
		preflight.CreatedReceiptRevision != createdRevision ||
		createdRevision <= created.CreateRevision ||
		created.ObservedAt.IsZero() ||
		preflight.ObservedAt.IsZero() ||
		preflight.ObservedAt.Before(created.ObservedAt) {
		return invalidPostgresReplication()
	}
	return nil
}

// MatchesServingNetworks requires the original exact endpoints until a later
// boot. Docker allocates new endpoint IDs at boot, so recovery additionally
// seals the exact current endpoint set under the original network topology.
func (preflight PostgresReplicationPrivateBridgeRetirementPreflight) MatchesServingNetworks(
	created PostgresReplicationCreatedPrivateBridge,
) bool {
	if preflight.RestartedAt.IsZero() {
		return preflight.ServingTopologySHA256 == "" && preflight.ServingNetworksSHA256 == created.ServingNetworksSHA256
	}
	return validPostgresReplicationCleanupInstant(preflight.RestartedAt) &&
		preflight.RestartedAt.After(created.ObservedAt) && !preflight.RestartedAt.After(preflight.ObservedAt) &&
		validFenceDigest(preflight.ServingNetworksSHA256) && validFenceDigest(created.ServingTopologySHA256) &&
		preflight.ServingTopologySHA256 == created.ServingTopologySHA256
}

// PostgresReplicationPrivateBridgeRetirementGrant permits one removal of the
// exact empty network. Replay permits only readback of its absence.
type PostgresReplicationPrivateBridgeRetirementGrant struct {
	Preflight  PostgresReplicationPrivateBridgeRetirementPreflight `json:"preflight"`
	Revision   int64                                               `json:"revision"`
	AdmittedAt time.Time                                           `json:"admitted_at"`
	ExpiresAt  time.Time                                           `json:"expires_at"`
	Replay     bool                                                `json:"replay"`
}

func (grant PostgresReplicationPrivateBridgeRetirementGrant) Validate(created PostgresReplicationCreatedPrivateBridge,
	createdRevision int64,
) error {
	if grant.Preflight.Validate(created, createdRevision) != nil || grant.Revision <= createdRevision ||
		grant.AdmittedAt.Before(grant.Preflight.ObservedAt) ||
		grant.AdmittedAt.Sub(grant.Preflight.ObservedAt) > PostgresReplicationPrivateBridgeRetirementWindow ||
		!grant.AdmittedAt.Before(grant.ExpiresAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationPrivateBridgeRetirementWindow {
		return invalidPostgresReplication()
	}
	return nil
}

type PostgresReplicationPrivateBridgeRetirementObservation struct {
	Scope                  workexecution.Input `json:"scope"`
	NetworkID              string              `json:"network_id"`
	CreatedReceiptRevision int64               `json:"created_receipt_revision"`
	ServingNetworksSHA256  string              `json:"serving_networks_sha256"`
	RestartedAt            time.Time           `json:"restarted_at,omitzero"`
	ServingTopologySHA256  string              `json:"serving_topology_sha256,omitempty"`
	ObservedAt             time.Time           `json:"observed_at"`
	Removed                bool                `json:"removed"`
	GrantRevision          int64               `json:"grant_revision"`
}

func (observed PostgresReplicationPrivateBridgeRetirementObservation) Validate(
	grant PostgresReplicationPrivateBridgeRetirementGrant,
) error {
	preflight := grant.Preflight
	if observed.RestartedAt != preflight.RestartedAt ||
		observed.ServingTopologySHA256 != preflight.ServingTopologySHA256 ||
		!observed.Removed ||
		observed.Scope != preflight.Scope ||
		observed.NetworkID != preflight.NetworkID ||
		observed.CreatedReceiptRevision != preflight.CreatedReceiptRevision ||
		observed.ServingNetworksSHA256 != preflight.ServingNetworksSHA256 ||
		observed.GrantRevision != grant.Revision ||
		observed.ObservedAt.Before(grant.AdmittedAt) {
		return invalidPostgresReplication()
	}
	return nil
}
