package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationWALUndoWindow = 30 * time.Second

// PostgresReplicationWALUndoGrant permits restoring only the original file
// from an exact, durably observed interrupted installation.
type PostgresReplicationWALUndoGrant struct {
	Observation         PostgresReplicationWALRecoveryObservation `json:"observation"`
	ObservationRevision int64                                     `json:"observation_revision"`
	Actor               workexecution.Identity                    `json:"actor"`
	Revision            int64                                     `json:"revision"`
	AdmittedAt          time.Time                                 `json:"admitted_at"`
	ExpiresAt           time.Time                                 `json:"expires_at"`
	Replay              bool                                      `json:"replay"`
}

func (grant PostgresReplicationWALUndoGrant) Validate(original workexecution.Attempt,
	install PostgresReplicationWALInstallGrant, actor workexecution.Identity,
) error {
	if grant.Observation.Validate(original, install) != nil || grant.ObservationRevision <= install.Revision ||
		grant.Revision <= grant.ObservationRevision || !validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		!validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(
			grant.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Observation.ObservedAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationWALUndoWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationWALRestored confirms the prior file inode, effective
// default policy, and positive absence of the attempt journal and its tombstone.
type PostgresReplicationWALRestored struct {
	UndoRevision   int64                                  `json:"undo_revision"`
	Actor          workexecution.Identity                 `json:"actor"`
	ActiveFile     PostgresStorageIdentity                `json:"active_file"`
	Source         postgres16protocol.ReplicationIdentity `json:"source"`
	ConfigLoadedAt time.Time                              `json:"config_loaded_at"`
	ObservedAt     time.Time                              `json:"observed_at"`
}

func (restored PostgresReplicationWALRestored) Validate(
	undo PostgresReplicationWALUndoGrant,
	actor workexecution.Identity,
) error {
	before := undo.Observation
	priorLSN, _ := postgres16protocol.ParseWALLSN(before.Source.FlushLSN)
	currentLSN, _ := postgres16protocol.ParseWALLSN(restored.Source.FlushLSN)
	if restored.UndoRevision != undo.Revision || undo.Revision <= 0 || restored.Actor != actor ||
		actor.Validate() != nil ||
		!restored.ActiveFile.Valid() ||
		restored.ActiveFile != before.Custody.PriorFile ||
		restored.Source.Validate() != nil ||
		restored.Source.SystemID != before.Source.SystemID ||
		restored.Source.Timeline != before.Source.Timeline ||
		currentLSN < priorLSN ||
		!validPostgresReplicationCleanupInstant(restored.ConfigLoadedAt) ||
		!validPostgresReplicationCleanupInstant(restored.ObservedAt) ||
		restored.ConfigLoadedAt.Before(before.ConfigLoadedAt) ||
		restored.ConfigLoadedAt.After(restored.ObservedAt) ||
		restored.ObservedAt.Before(undo.AdmittedAt) ||
		actor != undo.Actor && restored.ObservedAt.Before(undo.ExpiresAt) ||
		before.ActiveLimit > 0 &&
			(!restored.ConfigLoadedAt.After(before.ConfigLoadedAt) || restored.ConfigLoadedAt.Before(undo.AdmittedAt)) {
		return invalidPostgresReplication()
	}
	return nil
}
