package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationProtectedSourceFileUndoObservation binds the original
// undo marker and all preserved files to their observed placement after expiry.
type PostgresReplicationProtectedSourceFileUndoObservation struct {
	UndoRevision     int64                                `json:"undo_revision"`
	PreviousRevision int64                                `json:"previous_revision,omitempty"`
	Actor            workexecution.Identity               `json:"actor"`
	Files            PostgresReplicationSourceFileCustody `json:"files"`
	Marker           PostgresStorageIdentity              `json:"marker"`
	MarkedAt         time.Time                            `json:"marked_at"`
	ObservedAt       time.Time                            `json:"observed_at"`
}

func (observation PostgresReplicationProtectedSourceFileUndoObservation) Validate(
	undo PostgresReplicationProtectedSourceFileUndoGrant, actor workexecution.Identity,
) error {
	if observation.PreviousRevision != 0 {
		return invalidPostgresReplication()
	}
	return observation.validatePlacement(undo, actor, undo.Observation.Files, undo.AdmittedAt, undo.ExpiresAt)
}

func (observation PostgresReplicationProtectedSourceFileUndoObservation) ValidateAfterContinuation(
	undo PostgresReplicationProtectedSourceFileUndoGrant, previous PostgresReplicationProtectedSourceContinueUndoGrant,
	actor workexecution.Identity,
) error {
	if observation.PreviousRevision <= undo.Revision || observation.PreviousRevision != previous.Revision {
		return invalidPostgresReplication()
	}
	return observation.validatePlacement(
		undo,
		actor,
		previous.Observation.Files,
		previous.AdmittedAt,
		previous.ExpiresAt,
	)
}

func (observation PostgresReplicationProtectedSourceFileUndoObservation) validatePlacement(
	undo PostgresReplicationProtectedSourceFileUndoGrant, actor workexecution.Identity,
	before PostgresReplicationSourceFileCustody, admittedAt, expiresAt time.Time,
) error {
	if observation.UndoRevision != undo.Revision || undo.Revision <= 0 ||
		observation.Actor != actor || actor.Validate() != nil ||
		(before.State != PostgresReplicationSourcePublished && before.State != PostgresReplicationSourceHBAActive &&
			before.State != PostgresReplicationSourceStaged) ||
		!observation.Files.MatchesUndoPlacement(
			before,
		) || !validPostgresReplicationCleanupInstant(observation.ObservedAt) ||
		observation.ObservedAt.Before(expiresAt) {
		return invalidPostgresReplication()
	}
	if observation.Marker == (PostgresStorageIdentity{}) && observation.MarkedAt.IsZero() &&
		observation.Files == before {
		return nil
	}
	if !validPostgresReplicationCleanupInstant(observation.MarkedAt) || observation.MarkedAt.Before(admittedAt) ||
		!observation.MarkedAt.Before(expiresAt) || !observation.Marker.Valid() ||
		observation.Marker.Device != before.Journal.Device {
		return invalidPostgresReplication()
	}
	for _, file := range [...]PostgresStorageIdentity{before.HBA.Prior, before.HBA.Next, before.Auto.Prior,
		before.Auto.Next, before.Journal, before.TLSFiles[0], before.TLSFiles[1], before.TLSFiles[2]} {
		if observation.Marker == file {
			return invalidPostgresReplication()
		}
	}
	return nil
}

// PostgresReplicationProtectedSourceContinueUndoGrant authorizes only the
// remaining exchanges from a fresh observation of the original undo.
type PostgresReplicationProtectedSourceContinueUndoGrant struct {
	Observation         PostgresReplicationProtectedSourceFileUndoObservation `json:"observation"`
	ObservationRevision int64                                                 `json:"observation_revision"`
	Actor               workexecution.Identity                                `json:"actor"`
	Revision            int64                                                 `json:"revision"`
	AdmittedAt          time.Time                                             `json:"admitted_at"`
	ExpiresAt           time.Time                                             `json:"expires_at"`
	Replay              bool                                                  `json:"replay"`
}

func (grant PostgresReplicationProtectedSourceContinueUndoGrant) Validate(
	original workexecution.Attempt, install PostgresReplicationProtectedSourceInstallGrant,
	undo PostgresReplicationProtectedSourceFileUndoGrant, actor workexecution.Identity,
) error {
	undo.Replay = true
	observed := grant.Observation
	if undo.Validate(original, install, grant.Observation.Actor) != nil ||
		grant.ObservationRevision <= undo.Revision || grant.Revision <= grant.ObservationRevision ||
		observed.PreviousRevision != 0 && (observed.PreviousRevision <= undo.Revision ||
			observed.PreviousRevision >= grant.ObservationRevision) ||
		grant.Actor != grant.Observation.Actor || !validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(
			grant.AdmittedAt,
		) || grant.AdmittedAt.Before(grant.Observation.ObservedAt) ||
		!validPostgresReplicationCleanupInstant(grant.ExpiresAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationProtectedSourceFileUndoWindow {
		return invalidPostgresReplication()
	}
	if observed.PreviousRevision == 0 {
		return observed.Validate(undo, grant.Actor)
	}
	if observed.UndoRevision != undo.Revision || !observed.Files.MatchesUndoPlacement(undo.Observation.Files) ||
		!validPostgresReplicationCleanupInstant(observed.ObservedAt) || observed.ObservedAt.Before(undo.ExpiresAt) ||
		(observed.Marker.Valid() && (!validPostgresReplicationCleanupInstant(observed.MarkedAt) ||
			observed.MarkedAt.Before(undo.ExpiresAt) || !observed.MarkedAt.Before(observed.ObservedAt))) ||
		(!observed.Marker.Valid() && (observed.Marker != (PostgresStorageIdentity{}) || !observed.MarkedAt.IsZero())) {
		return invalidPostgresReplication()
	}
	return nil
}

// MatchesUndoPlacement allows only successive restoration of auto.conf and HBA
// with the originally bound inode identities and publication history intact.
func (files PostgresReplicationSourceFileCustody) MatchesUndoPlacement(
	before PostgresReplicationSourceFileCustody,
) bool {
	if before.State == PostgresReplicationSourceOriginal {
		return files == before
	}
	state := files.State
	files.State = before.State
	return files == before && (state == PostgresReplicationSourceStaged || state == before.State ||
		(before.State == PostgresReplicationSourcePublished && state == PostgresReplicationSourceHBAActive))
}
