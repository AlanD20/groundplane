package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationServingCreateWindow = 30 * time.Second

// PostgresReplicationServingCreateGrant authorizes creation of a dormant
// runtime against already transferred storage. It never authorizes Start.
type PostgresReplicationServingCreateGrant struct {
	Effect          backingchange.Effect `json:"effect"`
	StorageEvidence workexecution.Input  `json:"storage_evidence"`
	StorageRevision int64                `json:"storage_revision"`
	Revision        int64                `json:"revision"`
	AdmittedAt      time.Time            `json:"admitted_at"`
	ExpiresAt       time.Time            `json:"expires_at"`
	Replay          bool                 `json:"replay"`
}

func (grant PostgresReplicationServingCreateGrant) Validate() error {
	effect := grant.Effect
	if effect.Plan.Validate() != nil || effect.Step != backingchange.EnableCandidate || effect.Sequence != 4 ||
		effect.Target.Runtime.Validate() != nil || effect.After.Validate() != nil || effect.CandidateInput != (workexecution.Input{}) ||
		effect.FinalCommit != (workexecution.Input{}) || effect.EndpointEpoch != 0 || grant.StorageEvidence.Validate() != nil ||
		grant.StorageEvidence.ID != effect.Plan.ID || grant.StorageRevision <= 0 || grant.Revision <= grant.StorageRevision ||
		!postgresRollbackWireInstant(grant.AdmittedAt) || !postgresRollbackWireInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Location() != time.UTC || grant.ExpiresAt.Location() != time.UTC || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationServingCreateWindow {
		return invalidBackingChangeDelivery()
	}
	return nil
}

type PostgresReplicationServingCreated struct {
	GrantRevision   int64                   `json:"grant_revision"`
	StorageEvidence workexecution.Input     `json:"storage_evidence"`
	Candidate       DormantBackingCandidate `json:"candidate"`
	CreatedAt       time.Time               `json:"created_at"`
	ObservedAt      time.Time               `json:"observed_at"`
}

func (observed PostgresReplicationServingCreated) Validate(
	grant PostgresReplicationServingCreateGrant,
	transferred backingchange.PostgresReplicationStorageTransferObservation,
	private backingchange.PostgresReplicationVerifiedStandby,
) error {
	standby, privateErr := private.Generation()
	candidate, err := observed.Candidate.Generation()
	if grant.Validate() != nil || privateErr != nil || err != nil || grant.Effect.Target != standby ||
		grant.Effect.Plan != private.Preparation.Plan ||
		transferred.GrantRevision <= 0 ||
		transferred.GrantRevision >= grant.StorageRevision ||
		transferred.ObservedAt.After(grant.AdmittedAt) ||
		transferred.Data != private.Created.Placement.DataStorage ||
		observed.GrantRevision != grant.Revision ||
		observed.StorageEvidence != grant.StorageEvidence ||
		candidate == standby ||
		candidate.VolumeID != transferred.VolumeID ||
		transferred.VolumeID != private.CandidateVolume ||
		observed.Candidate.Input != private.CandidateInput ||
		observed.Candidate.LocalImageID != private.Created.Placement.ImageID ||
		observed.Candidate.ContainerID == private.Created.ContainerID ||
		observed.Candidate.ContainerID == private.Preparation.Source.Target.ContainerID ||
		observed.Candidate.DataDevice != transferred.Data.Device ||
		observed.Candidate.DataInode != transferred.Data.Inode ||
		!validPostgresBridgeWireInstant(observed.CreatedAt, grant.AdmittedAt, grant.ExpiresAt) ||
		!postgresRollbackWireInstant(observed.ObservedAt) ||
		observed.ObservedAt.Location() != time.UTC ||
		observed.ObservedAt.Before(observed.CreatedAt) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func (observed PostgresReplicationServingCreated) Reference(
	grant PostgresReplicationServingCreateGrant,
	transferred backingchange.PostgresReplicationStorageTransferObservation,
	private backingchange.PostgresReplicationVerifiedStandby,
) (workexecution.Input, error) {
	if err := observed.Validate(grant, transferred, private); err != nil {
		return workexecution.Input{}, err
	}
	encoded, err := json.Marshal(observed)
	if err != nil || len(encoded) > maximumPostgresReplicationBridgePayload {
		return workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return instanceRestoreArtifactReference(grant.Effect.Plan.ID, encoded), nil
}
