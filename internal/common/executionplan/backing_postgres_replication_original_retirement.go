package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationOriginalRetirementWindow = 2 * time.Minute

// PostgresReplicationOriginalRetirementBasis binds a retained original
// runtime to the exact candidate already verified through the consumer endpoint.
type PostgresReplicationOriginalRetirementBasis struct {
	ServingRevision int64                                                   `json:"serving_revision"`
	ServingProof    workexecution.Input                                     `json:"serving_proof"`
	Serving         PostgresServingObservation                              `json:"serving"`
	Fence           backingchange.PostgresReplicationWriterFenceObservation `json:"fence"`
}

func (basis PostgresReplicationOriginalRetirementBasis) Validate() error {
	fence := basis.Fence.Intent
	original, candidate := fence.Original, basis.Serving.Candidate.Prepared
	if basis.Serving.Validate() != nil ||
		basis.ServingProof.Validate() != nil || basis.ServingProof.ID != fence.Effect.Plan.ID ||
		basis.ServingRevision <= basis.Fence.GrantRevision || candidate.ContainerID == original.Target.ContainerID ||
		candidate.DataVolumeID == original.Target.DataVolumeID || candidate.DataVolumeID != fence.Standby.VolumeID ||
		candidate.DataDevice == original.Storage.Device &&
			candidate.DataInode == original.Storage.Inode ||
		basis.Serving.ObservedAt.Before(basis.Fence.ObservedAt) {
		return invalidBackingChangeDelivery()
	}
	_, err := basis.Fence.Reference()
	return err
}

type PostgresReplicationOriginalRetirementGrant struct {
	Basis      PostgresReplicationOriginalRetirementBasis `json:"basis"`
	Revision   int64                                      `json:"revision"`
	AdmittedAt time.Time                                  `json:"admitted_at"`
	ExpiresAt  time.Time                                  `json:"expires_at"`
	Replay     bool                                       `json:"replay"`
}

func (grant PostgresReplicationOriginalRetirementGrant) Validate() error {
	if grant.Basis.Validate() != nil || grant.Revision <= grant.Basis.ServingRevision ||
		!canonicalPostgresRetirementTime(grant.AdmittedAt) || !canonicalPostgresRetirementTime(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Basis.Serving.ObservedAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationOriginalRetirementWindow {
		return invalidBackingChangeDelivery()
	}
	return nil
}

// PostgresReplicationOriginalRetired confirms the exact source stopped cleanly
// with restart disabled, and that its retained data inode remains intact.
type PostgresReplicationOriginalRetired struct {
	GrantRevision int64                                 `json:"grant_revision"`
	ContainerID   string                                `json:"container_id"`
	Storage       backingchange.PostgresStorageIdentity `json:"storage"`
	StartedAt     time.Time                             `json:"started_at"`
	FinishedAt    time.Time                             `json:"finished_at"`
	ObservedAt    time.Time                             `json:"observed_at"`
	RestartPolicy backingchange.RestartPolicy           `json:"restart_policy"`
	ExitedCleanly bool                                  `json:"exited_cleanly"`
}

func (observed PostgresReplicationOriginalRetired) Validate(grant PostgresReplicationOriginalRetirementGrant) error {
	original := grant.Basis.Fence.Intent.Original
	if grant.Validate() != nil || observed.GrantRevision != grant.Revision ||
		observed.ContainerID != original.Target.ContainerID ||
		observed.Storage != original.Storage ||
		!canonicalPostgresRetirementTime(observed.StartedAt) ||
		!observed.StartedAt.Equal(original.Target.StartedAt) ||
		!canonicalPostgresRetirementTime(observed.FinishedAt) ||
		!observed.FinishedAt.After(observed.StartedAt) ||
		observed.FinishedAt.Before(grant.AdmittedAt) ||
		!observed.FinishedAt.Before(grant.ExpiresAt) ||
		!canonicalPostgresRetirementTime(observed.ObservedAt) ||
		observed.ObservedAt.Before(observed.FinishedAt) ||
		!observed.ExitedCleanly ||
		observed.RestartPolicy != (backingchange.RestartPolicy{Name: "no"}) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

// Reference seals the exact stopped-source observation under the approved serving plan.
func (observed PostgresReplicationOriginalRetired) Reference(
	grant PostgresReplicationOriginalRetirementGrant,
) (workexecution.Input, error) {
	if err := observed.Validate(grant); err != nil {
		return workexecution.Input{}, err
	}
	encoded, err := json.Marshal(observed)
	if err != nil || len(encoded) > maximumPostgresReplicationBridgePayload {
		return workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return instanceRestoreArtifactReference(grant.Basis.ServingProof.ID, encoded), nil
}

func canonicalPostgresRetirementTime(at time.Time) bool {
	return postgresRollbackWireInstant(at) && at.Location() == time.UTC
}
