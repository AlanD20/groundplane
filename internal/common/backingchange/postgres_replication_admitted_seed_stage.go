package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationAdmittedSeedStageRetirementWindow = 60 * time.Second

type PostgresReplicationAdmittedSeedStageObservation struct {
	OperationStorage      PostgresStorageIdentity `json:"operation_storage"`
	StageStorage          PostgresStorageIdentity `json:"stage_storage"`
	VolumePresent         bool                    `json:"volume_present"`
	Nonempty              bool                    `json:"nonempty"`
	HelperRemovedRevision int64                   `json:"helper_removed_revision"`
	SlotAbsenceRevision   int64                   `json:"slot_absence_revision"`
	ObservedAt            time.Time               `json:"observed_at"`
}

func (observation PostgresReplicationAdmittedSeedStageObservation) Validate(original workexecution.Attempt,
	launch PostgresReplicationSeedLaunch, launchRevision, helperRemovedRevision, slotAbsenceRevision int64,
) error {
	if original.Validate() != nil || original.StartedAt == nil || original.Direction != workexecution.Forward ||
		original.Executor.Executor != workexecution.Agent || launch.Validate(original.ID) != nil ||
		launchRevision <= launch.SlotReceiptRevision || helperRemovedRevision <= launchRevision || slotAbsenceRevision <= helperRemovedRevision ||
		observation.HelperRemovedRevision != helperRemovedRevision || observation.SlotAbsenceRevision != slotAbsenceRevision ||
		observation.StageStorage != launch.StageStorage || !observation.OperationStorage.Valid() ||
		observation.OperationStorage == observation.StageStorage || observation.OperationStorage.Device != observation.StageStorage.Device ||
		!validPostgresReplicationCleanupInstant(
			observation.ObservedAt,
		) || observation.ObservedAt.Before(original.Deadline) {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationAdmittedSeedStageGrant permits deterministic cleanup of
// one exact private stage. Replay can resume that same bounded retirement.
type PostgresReplicationAdmittedSeedStageGrant struct {
	Observation PostgresReplicationAdmittedSeedStageObservation `json:"observation"`
	Actor       workexecution.Identity                          `json:"actor"`
	Revision    int64                                           `json:"revision"`
	AdmittedAt  time.Time                                       `json:"admitted_at"`
	ExpiresAt   time.Time                                       `json:"expires_at"`
	Replay      bool                                            `json:"replay"`
}

func (grant PostgresReplicationAdmittedSeedStageGrant) Validate(original workexecution.Attempt,
	launch PostgresReplicationSeedLaunch, launchRevision, helperRemovedRevision, slotAbsenceRevision int64,
	actor workexecution.Identity,
) error {
	if grant.Observation.Validate(
		original,
		launch,
		launchRevision,
		helperRemovedRevision,
		slotAbsenceRevision,
	) != nil ||
		grant.Revision <= slotAbsenceRevision ||
		!validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		!validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(grant.AdmittedAt) ||
		!validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Observation.ObservedAt) ||
		grant.AdmittedAt.Sub(grant.Observation.ObservedAt) > PostgresReplicationAdmittedSeedStageRetirementWindow ||
		!grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationAdmittedSeedStageRetirementWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationAdmittedSeedStageRetired confirms verified absence of the
// exact original and retired directories and the Docker bind volume.
type PostgresReplicationAdmittedSeedStageRetired struct {
	GrantRevision int64                  `json:"grant_revision"`
	Actor         workexecution.Identity `json:"actor"`
	ObservedAt    time.Time              `json:"observed_at"`
}

func (retired PostgresReplicationAdmittedSeedStageRetired) Validate(grant PostgresReplicationAdmittedSeedStageGrant,
	actor workexecution.Identity,
) error {
	if retired.GrantRevision != grant.Revision || grant.Revision <= 0 || retired.Actor != actor ||
		actor.Validate() != nil ||
		!validPostgresReplicationCleanupInstant(retired.ObservedAt) ||
		retired.ObservedAt.Before(grant.AdmittedAt) ||
		actor != grant.Actor && retired.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	return nil
}
