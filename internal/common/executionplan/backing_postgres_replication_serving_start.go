package executionplan

import (
	"encoding/json"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationServingStartWindow = 15 * time.Second

type PostgresReplicationServingStartGrant struct {
	Effect          backingchange.Effect              `json:"effect"`
	Created         PostgresReplicationServingCreated `json:"created"`
	CreatedEvidence workexecution.Input               `json:"created_evidence"`
	CreatedRevision int64                             `json:"created_revision"`
	Revision        int64                             `json:"revision"`
	AdmittedAt      time.Time                         `json:"admitted_at"`
	ExpiresAt       time.Time                         `json:"expires_at"`
	Replay          bool                              `json:"replay"`
}

func (grant PostgresReplicationServingStartGrant) Validate() error {
	effect, created := grant.Effect, grant.Created
	candidate, err := created.Candidate.Generation()
	if effect.Plan.Validate() != nil || effect.Step != backingchange.EnableCandidate || effect.Sequence != 4 ||
		effect.Target.Runtime.Validate() != nil || effect.After.Validate() != nil || effect.CandidateInput != (workexecution.Input{}) ||
		effect.FinalCommit != (workexecution.Input{}) || effect.EndpointEpoch != 0 || err != nil || candidate == effect.Target ||
		candidate.VolumeID != effect.Target.VolumeID || created.StorageEvidence.Validate() != nil || created.StorageEvidence.ID != effect.Plan.ID ||
		grant.CreatedEvidence.Validate() != nil || grant.CreatedEvidence.ID != effect.Plan.ID || grant.CreatedEvidence == created.StorageEvidence ||
		created.GrantRevision <= 0 || grant.CreatedRevision <= created.GrantRevision || grant.Revision <= grant.CreatedRevision ||
		!postgresRollbackWireInstant(
			created.CreatedAt,
		) || !postgresRollbackWireInstant(created.ObservedAt) || created.ObservedAt.Before(created.CreatedAt) ||
		!postgresRollbackWireInstant(grant.AdmittedAt) || !postgresRollbackWireInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Location() != time.UTC || grant.ExpiresAt.Location() != time.UTC || grant.AdmittedAt.Before(created.ObservedAt) ||
		!grant.ExpiresAt.After(
			grant.AdmittedAt,
		) || grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationServingStartWindow {
		return invalidBackingChangeDelivery()
	}
	return nil
}

// PostgresReplicationServingStarted binds the exact started container to the
// promoted PostgreSQL lineage and to the approved serving network attachment.
type PostgresReplicationServingStarted struct {
	GrantRevision   int64                                  `json:"grant_revision"`
	CreatedEvidence workexecution.Input                    `json:"created_evidence"`
	StartedAt       time.Time                              `json:"started_at"`
	ObservedAt      time.Time                              `json:"observed_at"`
	Network         string                                 `json:"network"`
	NetworkID       string                                 `json:"network_id"`
	EndpointID      string                                 `json:"endpoint_id"`
	Address         netip.Addr                             `json:"address"`
	Identity        postgres16protocol.ReplicationIdentity `json:"identity"`
}

func (observed PostgresReplicationServingStarted) Validate(grant PostgresReplicationServingStartGrant,
	shutdown backingchange.PostgresReplicationPrivateShutdownObservation,
) error {
	started := StartedBackingPostgresCandidate{Prepared: grant.Created.Candidate, StartedAt: observed.StartedAt,
		Network: observed.Network, NetworkID: observed.NetworkID, EndpointID: observed.EndpointID, Address: observed.Address.String()}
	checkpoint, current := shutdown.Checkpoint, observed.Identity
	minimum, _ := postgres16protocol.ParseWALLSN(checkpoint.FlushLSN)
	actual, _ := postgres16protocol.ParseWALLSN(current.FlushLSN)
	if grant.Validate() != nil || started.Validate() != nil || !observed.Address.Is4() ||
		observed.NetworkID == observed.EndpointID ||
		observed.GrantRevision != grant.Revision ||
		observed.CreatedEvidence != grant.CreatedEvidence ||
		!validPostgresBridgeWireInstant(observed.StartedAt, grant.AdmittedAt, grant.ExpiresAt) ||
		!postgresRollbackWireInstant(observed.ObservedAt) ||
		observed.ObservedAt.Location() != time.UTC ||
		observed.ObservedAt.Before(observed.StartedAt) ||
		checkpoint.Validate() != nil ||
		current.Validate() != nil ||
		checkpoint.SystemID != current.SystemID ||
		checkpoint.Timeline != current.Timeline ||
		actual < minimum {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func (observed PostgresReplicationServingStarted) Reference(grant PostgresReplicationServingStartGrant,
	shutdown backingchange.PostgresReplicationPrivateShutdownObservation,
) (workexecution.Input, error) {
	if err := observed.Validate(grant, shutdown); err != nil {
		return workexecution.Input{}, err
	}
	encoded, err := json.Marshal(observed)
	if err != nil || len(encoded) > maximumPostgresReplicationBridgePayload {
		return workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return instanceRestoreArtifactReference(grant.Effect.Plan.ID, encoded), nil
}
