package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationSeedStageRetirementWindow = 15 * time.Second

// PostgresReplicationSeedStageState records the exact attempt directory and
// its empty payload. The zero state asserts absence of both directory and volume.
type PostgresReplicationSeedStageState struct {
	Operation     PostgresStorageIdentity `json:"operation,omitzero"`
	Payload       PostgresStorageIdentity `json:"payload,omitzero"`
	VolumePresent bool                    `json:"volume_present"`
}

func (stage PostgresReplicationSeedStageState) valid() bool {
	if stage == (PostgresReplicationSeedStageState{}) {
		return true
	}
	if !stage.Operation.Valid() {
		return false
	}
	if stage.Payload == (PostgresStorageIdentity{}) {
		return !stage.VolumePresent
	}
	return stage.Payload.Valid() && stage.Payload.Device == stage.Operation.Device &&
		stage.Payload.Inode != stage.Operation.Inode
}

type PostgresReplicationSeedStagePreflight struct {
	TaskID              string                            `json:"task_id"`
	AttemptID           string                            `json:"attempt_id"`
	SlotAbsenceRevision int64                             `json:"slot_absence_revision"`
	Stage               PostgresReplicationSeedStageState `json:"stage"`
	ObservedAt          time.Time                         `json:"observed_at"`
}

func (before PostgresReplicationSeedStagePreflight) Validate(
	original workexecution.Attempt,
	slotAbsenceRevision int64,
) error {
	if original.Validate() != nil || original.StartedAt == nil || original.Direction != workexecution.Forward ||
		original.Executor.Executor != workexecution.Agent || before.TaskID != original.TaskID || before.AttemptID != original.ID ||
		slotAbsenceRevision <= 0 || before.SlotAbsenceRevision != slotAbsenceRevision || !before.Stage.valid() ||
		!validPostgresReplicationCleanupInstant(before.ObservedAt) || before.ObservedAt.Before(original.Deadline) {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationSeedStageGrant permits one retirement of an exact unused
// seed stage. Reopening an existing grant permits absence verification only.
type PostgresReplicationSeedStageGrant struct {
	Preflight  PostgresReplicationSeedStagePreflight `json:"preflight"`
	Actor      workexecution.Identity                `json:"actor"`
	Revision   int64                                 `json:"revision"`
	AdmittedAt time.Time                             `json:"admitted_at"`
	ExpiresAt  time.Time                             `json:"expires_at"`
	Replay     bool                                  `json:"replay"`
}

func (grant PostgresReplicationSeedStageGrant) Validate(original workexecution.Attempt, slotAbsenceRevision int64,
	actor workexecution.Identity,
) error {
	if grant.Preflight.Validate(original, slotAbsenceRevision) != nil || grant.Revision <= slotAbsenceRevision ||
		!validPostgresReplicationCleanupActor(
			original.Executor,
			grant.Actor,
		) || !validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(
			grant.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Preflight.ObservedAt) ||
		grant.AdmittedAt.Sub(grant.Preflight.ObservedAt) > PostgresReplicationSeedStageRetirementWindow ||
		!grant.ExpiresAt.After(
			grant.AdmittedAt,
		) || grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationSeedStageRetirementWindow {
		return invalidPostgresReplication()
	}
	return nil
}

type PostgresReplicationSeedStageRetired struct {
	GrantRevision int64                                 `json:"grant_revision"`
	Actor         workexecution.Identity                `json:"actor"`
	Observed      PostgresReplicationSeedStagePreflight `json:"observed"`
}

func (retired PostgresReplicationSeedStageRetired) Validate(
	grant PostgresReplicationSeedStageGrant,
	actor workexecution.Identity,
) error {
	before, after := grant.Preflight, retired.Observed
	if retired.GrantRevision != grant.Revision || retired.Actor != actor || actor.Validate() != nil ||
		after.Stage != (PostgresReplicationSeedStageState{}) || after.TaskID != before.TaskID || after.AttemptID != before.AttemptID ||
		after.SlotAbsenceRevision != before.SlotAbsenceRevision || !validPostgresReplicationCleanupInstant(after.ObservedAt) ||
		after.ObservedAt.Before(grant.AdmittedAt) || actor != grant.Actor && after.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	return nil
}
