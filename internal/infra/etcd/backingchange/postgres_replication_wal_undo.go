package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationWALUndoKind = "backing-change-postgres-replication-wal-undo"

type storedPostgresReplicationWALUndo struct {
	Forward               AttemptRef             `json:"forward"`
	Actor                 workexecution.Identity `json:"actor"`
	ExecutorRevision      int64                  `json:"executor_revision"`
	ObservationRevision   int64                  `json:"observation_revision"`
	ObservationEvidence   workexecution.Input    `json:"observation_evidence"`
	BridgeRetiredRevision int64                  `json:"bridge_retired_revision,omitempty"`
	BridgeRetiredEvidence workexecution.Input    `json:"bridge_retired_evidence,omitzero"`
	AdmittedAt            time.Time              `json:"admitted_at"`
	ExpiresAt             time.Time              `json:"expires_at"`
}

func postgresReplicationWALUndoKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-wal-undo"
}

type InterruptedPostgresReplicationWALUndo struct {
	InterruptedPostgresReplicationWAL
	Undo         change.PostgresReplicationWALUndoGrant
	UndoEvidence workexecution.Input
}

type PreparedInterruptedPostgresReplicationWALUndo struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationWALUndoGrant
	Evidence       workexecution.Input
	ReplayRevision int64
}

// ReadInterruptedPostgresReplicationWALUndo reopens the exact observed
// before-bridge boundary. An existing grant permits readback only.
func (repository *Repository) ReadInterruptedPostgresReplicationWALUndo(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (InterruptedPostgresReplicationWALUndo, error) {
	var zero InterruptedPostgresReplicationWALUndo
	wal, err := repository.ReadInterruptedPostgresReplicationWAL(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	key, restored := postgresReplicationWALUndoKey(ref.WorkID), postgresReplicationWALRestoredKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, restored)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[1] != nil {
		return zero, invalidPostgresReplicationWALUndo()
	}
	wal.Conditions, err = wal.joinReplicationCleanupConditions(wal.Conditions, []keyvalue.Condition{{Key: restored}})
	if err != nil {
		return zero, err
	}
	if row := rows[0]; row != nil {
		return repository.openInterruptedPostgresReplicationWALUndo(ctx, ref, revision, wal, row, at)
	}
	if wal.ObservationRevision == 0 {
		return zero, invalidPostgresReplicationWALUndo()
	}
	wal.Conditions, err = wal.joinReplicationCleanupConditions(wal.Conditions, []keyvalue.Condition{{Key: key}})
	return InterruptedPostgresReplicationWALUndo{InterruptedPostgresReplicationWAL: wal}, err
}

func (repository *Repository) openInterruptedPostgresReplicationWALUndo(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	wal InterruptedPostgresReplicationWAL,
	row *keyvalue.KeyValue,
	at time.Time,
) (InterruptedPostgresReplicationWALUndo, error) {
	var zero InterruptedPostgresReplicationWALUndo
	key := postgresReplicationWALUndoKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationWALUndo](postgresReplicationWALUndoKind, row, key, revision)
	if err != nil || row.Version != 1 || saved.Forward != ref || saved.ObservationRevision >= row.ModRevision ||
		saved.ExecutorRevision <= max(
			wal.Grant.Revision,
			wal.InstalledRevision,
		) || saved.ExecutorRevision >= saved.ObservationRevision ||
		saved.ExecutorRevision > wal.executorRevision || !validBridgeRetirementActor(ref.Executor, wal.Replacement, saved.Actor) ||
		saved.BridgeRetiredRevision != wal.BridgeRetiredRevision || saved.BridgeRetiredEvidence != wal.BridgeRetiredEvidence ||
		saved.AdmittedAt.After(at) || saved.Actor != wal.Replacement && at.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationWALUndoWindow)) {
		return zero, invalidPostgresReplicationWALUndo()
	}
	observation := wal
	observation.Replacement = saved.Actor
	if err := repository.readInterruptedPostgresReplicationWALObservation(ctx, ref, revision, &observation, at); err != nil {
		return zero, err
	}
	if observation.ObservationRevision != saved.ObservationRevision ||
		observation.ObservationEvidence != saved.ObservationEvidence ||
		observation.ObservationRecordedAt.After(saved.AdmittedAt) {
		return zero, invalidPostgresReplicationWALUndo()
	}
	grant := change.PostgresReplicationWALUndoGrant{
		Observation:         observation.Observation,
		ObservationRevision: saved.ObservationRevision,
		Actor:               saved.Actor,
		Revision:            row.ModRevision,
		AdmittedAt:          saved.AdmittedAt,
		ExpiresAt:           saved.ExpiresAt,
		Replay:              true,
	}
	if grant.Validate(wal.Forward, wal.Grant, wal.Replacement) != nil {
		return zero, invalidPostgresReplicationWALUndo()
	}
	wal.Conditions, err = wal.joinReplicationCleanupConditions(
		observation.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: row.ModRevision}},
	)
	return InterruptedPostgresReplicationWALUndo{InterruptedPostgresReplicationWAL: wal, Undo: grant,
		UndoEvidence: evidence(row.Value, wal.Cutover.Plan)}, err
}

func (repository *Repository) PrepareInterruptedPostgresReplicationWALUndo(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision int64,
	at time.Time,
) (PreparedInterruptedPostgresReplicationWALUndo, error) {
	var zero PreparedInterruptedPostgresReplicationWALUndo
	scope, err := repository.ReadInterruptedPostgresReplicationWALUndo(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationWALUndo{Change: workqueue.Change{Conditions: scope.Conditions}}
	if scope.Undo.Revision != 0 {
		if observationRevision != scope.Undo.ObservationRevision {
			return zero, invalidPostgresReplicationWALUndo()
		}
		result.Grant, result.Evidence, result.ReplayRevision = scope.Undo, scope.UndoEvidence, scope.Undo.Revision
		return result, nil
	}
	if observationRevision != scope.ObservationRevision || at.Before(scope.ObservationRecordedAt) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() || !recordcodec.IsCanonicalUTC(at) {
		return zero, invalidPostgresReplicationWALUndo()
	}
	grant := change.PostgresReplicationWALUndoGrant{
		Observation:         scope.Observation,
		ObservationRevision: observationRevision,
		Actor:               actor,
		AdmittedAt:          at,
		ExpiresAt:           at.Add(change.PostgresReplicationWALUndoWindow),
	}
	prospective := grant
	prospective.Revision = revision + 1
	if prospective.Validate(scope.Forward, scope.Grant, actor) != nil {
		return zero, invalidPostgresReplicationWALUndo()
	}
	raw, err := encode(postgresReplicationWALUndoKind, storedPostgresReplicationWALUndo{
		Forward: ref, Actor: actor, ExecutorRevision: scope.executorRevision, ObservationRevision: observationRevision,
		ObservationEvidence: scope.ObservationEvidence, AdmittedAt: at, ExpiresAt: grant.ExpiresAt,
		BridgeRetiredRevision: scope.BridgeRetiredRevision, BridgeRetiredEvidence: scope.BridgeRetiredEvidence,
	})
	if err != nil {
		return zero, err
	}
	result.Grant, result.Evidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationWALUndoKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func invalidPostgresReplicationWALUndo() error {
	return conflict(
		"PostgreSQL WAL restoration requires its exact interrupted source, observed file custody, and undo grant",
	)
}
