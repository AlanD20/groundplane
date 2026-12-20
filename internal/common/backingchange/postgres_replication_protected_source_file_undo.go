package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationProtectedSourceFileUndoWindow = 30 * time.Second

// PostgresReplicationProtectedSourceFileUndoGrant authorizes restoring only
// the original HBA and auto.conf inodes from the exact observed placement.
type PostgresReplicationProtectedSourceFileUndoGrant struct {
	Observation         PostgresReplicationProtectedSourceRecoveryObservation `json:"observation"`
	ObservationRevision int64                                                 `json:"observation_revision"`
	Actor               workexecution.Identity                                `json:"actor"`
	Revision            int64                                                 `json:"revision"`
	AdmittedAt          time.Time                                             `json:"admitted_at"`
	ExpiresAt           time.Time                                             `json:"expires_at"`
	Replay              bool                                                  `json:"replay"`
}

func (grant PostgresReplicationProtectedSourceFileUndoGrant) Validate(original workexecution.Attempt,
	install PostgresReplicationProtectedSourceInstallGrant, actor workexecution.Identity,
) error {
	if grant.Observation.Validate(original, install) != nil || grant.ObservationRevision <= install.Revision ||
		grant.Revision <= grant.ObservationRevision || !validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		!validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(
			grant.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Observation.ObservedAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationProtectedSourceFileUndoWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationProtectedSourceFilesRestored proves original inodes are
// active and the authorized journal and TLS files remain in exact custody.
type PostgresReplicationProtectedSourceFilesRestored struct {
	ContinuationRevision int64                      `json:"continuation_revision,omitempty"`
	UndoRevision         int64                      `json:"undo_revision"`
	Actor                workexecution.Identity     `json:"actor"`
	ActiveHBA            PostgresStorageIdentity    `json:"active_hba"`
	ActiveAuto           PostgresStorageIdentity    `json:"active_auto"`
	Journal              PostgresStorageIdentity    `json:"journal,omitzero"`
	TLSFiles             [3]PostgresStorageIdentity `json:"tls_files,omitzero"`
	ObservedAt           time.Time                  `json:"observed_at"`
}

func (restored PostgresReplicationProtectedSourceFilesRestored) Validate(
	undo PostgresReplicationProtectedSourceFileUndoGrant,
	actor workexecution.Identity,
) error {
	if restored.ContinuationRevision != 0 || restored.UndoRevision != undo.Revision || undo.Revision <= 0 ||
		restored.Actor != actor ||
		actor.Validate() != nil ||
		!restored.MatchesOriginalFiles(undo.Observation) ||
		!validPostgresReplicationCleanupInstant(restored.ObservedAt) ||
		restored.ObservedAt.Before(undo.AdmittedAt) ||
		actor != undo.Actor && restored.ObservedAt.Before(undo.ExpiresAt) {
		return invalidPostgresReplication()
	}
	return nil
}

func (restored PostgresReplicationProtectedSourceFilesRestored) ValidateContinuation(
	undo PostgresReplicationProtectedSourceFileUndoGrant, grant PostgresReplicationProtectedSourceContinueUndoGrant,
	actor workexecution.Identity,
) error {
	if restored.ContinuationRevision != grant.Revision || grant.Revision <= undo.Revision ||
		restored.ObservedAt.Before(grant.AdmittedAt) ||
		actor != grant.Actor && (!grant.Replay || restored.ObservedAt.Before(grant.ExpiresAt)) {
		return invalidPostgresReplication()
	}
	restored.ContinuationRevision = 0
	return restored.Validate(undo, actor)
}

func (restored PostgresReplicationProtectedSourceFilesRestored) MatchesOriginalFiles(
	observed PostgresReplicationProtectedSourceRecoveryObservation,
) bool {
	before := observed.Files
	return restored.ActiveHBA.Valid() && restored.ActiveAuto.Valid() &&
		restored.ActiveHBA == before.HBA.Prior && restored.ActiveAuto == before.Auto.Prior &&
		restored.Journal == before.Journal && restored.TLSFiles == before.TLSFiles
}
