package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresRollbackFenceGrantKind = "backing-change-postgres-rollback-fence-grant"
	postgresRollbackPreflightAge   = 15 * time.Second
)

// PostgresRollbackPreflight is the authenticated Agent's exact read-only
// inspection of the original fence and the still-serving replacement.
type PostgresRollbackPreflight struct {
	Original   PostgresFencePresent                          `json:"original"`
	Serving    executionplan.StartedBackingPostgresCandidate `json:"serving"`
	ObservedAt time.Time                                     `json:"observed_at"`
}

type storedPostgresRollbackFenceGrant struct {
	Attempt      AttemptRef                `json:"attempt"`
	Effect       change.RollbackEffect     `json:"effect"`
	Preflight    PostgresRollbackPreflight `json:"preflight"`
	RecordedAt   time.Time                 `json:"recorded_at"`
	LockRevision int64                     `json:"lock_revision"`
}

type PreparedPostgresRollbackFenceGrant struct {
	Change         workqueue.Change
	Effect         change.RollbackEffect
	ReplayRevision int64
	RecordedAt     time.Time
}

func postgresRollbackFenceGrantKey(workID string) string {
	return postgresRollbackStateKey(workID) + "/fence-current-grant"
}

// PrepareDirectPostgresRollbackFenceGrant prepares the first native rollback
// effect only after ordinary Start and authenticated preflight. The controller
// joins its current channel/session guards before committing. A saved revision
// is inspection-only replay, not renewed permission to dispatch a Docker write.
func (repository *Repository) PrepareDirectPostgresRollbackFenceGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	preflight PostgresRollbackPreflight,
	at time.Time,
) (PreparedPostgresRollbackFenceGrant, error) {
	var zero PreparedPostgresRollbackFenceGrant
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	attempt := view.Attempt.Attempt
	task := view.Work.Task.Task
	if loaded.receipt != nil || !backupruntime.ValidBackupRuntimeInstant(at) ||
		view.Work.Item.Item.Phase != workexecution.Running ||
		attempt.StartedAt == nil ||
		at.Before(*attempt.StartedAt) ||
		!at.Before(attempt.Deadline) ||
		!at.Before(task.Deadline) {
		return zero, conflict("PostgreSQL rollback cannot grant fencing outside its running native attempt")
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, view)
	if err != nil {
		return zero, err
	}
	guards := append(loaded.guards, claims...)
	if err := validatePostgresRollbackPreflight(loaded.source, preflight, *attempt.StartedAt, at); err != nil {
		return zero, err
	}
	if loaded.grant != nil {
		if loaded.grant.Preflight != preflight {
			return zero, conflict("PostgreSQL rollback FenceCurrent replay changed its approved preflight")
		}
		return PreparedPostgresRollbackFenceGrant{Change: workqueue.Change{Conditions: guards},
			Effect: loaded.grant.Effect, ReplayRevision: loaded.grantRevision, RecordedAt: loaded.grant.RecordedAt}, nil
	}
	if at.Sub(preflight.ObservedAt) > postgresRollbackPreflightAge {
		return zero, conflict("PostgreSQL rollback preflight expired before its first fence grant")
	}
	if err := repository.checkLogicalPostgresRollbackFenceBudget(ctx, ref, view, loaded.source.Forward,
		loaded.source.ForwardAttempt, loaded.source.replacementAccessRevision, loaded.guards, loaded.state.Locks,
		loaded.stateRevision); err != nil {
		return zero, err
	}
	return preparePostgresRollbackFenceTransition(loaded, ref, preflight, at, guards)
}

func validatePostgresRollbackPreflight(
	source PostgresRollbackSource,
	observed PostgresRollbackPreflight,
	started, at time.Time,
) error {
	if !backupruntime.ValidBackupRuntimeInstant(observed.ObservedAt) || observed.ObservedAt.Before(started) ||
		observed.ObservedAt.Before(source.Serving.ObservedAt) || observed.ObservedAt.After(at) ||
		observed.Original != source.OriginalFence || !observed.Original.Storage.Valid() ||
		observed.Original.Status != "exited" || observed.Original.ExitCode != 0 || !observed.Original.RestartDisabled ||
		observed.Original.ContainerID != source.OriginalRuntime.Target.ContainerID ||
		!observed.Original.StartedAt.Equal(source.OriginalRuntime.Target.StartedAt) ||
		observed.Original.FinishedAt.IsZero() || observed.Original.FinishedAt.Before(observed.Original.StartedAt) ||
		observed.Original.FinishedAt.After(observed.ObservedAt) ||
		observed.Serving.Validate() != nil || observed.Serving != source.Serving.Candidate ||
		source.Forward.Operation != change.ChangeRuntime &&
			observed.Original.FinishedAt.After(observed.Serving.StartedAt) ||
		source.Forward.Operation == change.ChangeRuntime &&
			observed.Original.FinishedAt.Before(source.Serving.ObservedAt) ||
		observed.Original.Storage == (change.PostgresStorageIdentity{Device: observed.Serving.Prepared.DataDevice, Inode: observed.Serving.Prepared.DataInode}) {
		return conflict(
			"PostgreSQL rollback preflight differs from its cleanly fenced predecessor or committed serving candidate",
		)
	}
	return nil
}

func preparePostgresRollbackFenceTransition(loaded postgresRollbackSnapshot, ref AttemptRef,
	preflight PostgresRollbackPreflight, at time.Time, guards []keyvalue.Condition,
) (PreparedPostgresRollbackFenceGrant, error) {
	var zero PreparedPostgresRollbackFenceGrant
	progress, err := loaded.state.Progress.Begin(loaded.state.Plan)
	if err != nil {
		return zero, err
	}
	effect := *progress.Pending
	if effect.Sequence != 1 || effect.Step != change.FenceCurrent {
		return zero, conflict("PostgreSQL rollback first grant is not FenceCurrent")
	}
	grant := storedPostgresRollbackFenceGrant{Attempt: ref, Effect: effect, Preflight: preflight,
		RecordedAt: at, LockRevision: loaded.stateRevision}
	event, err := encode(postgresRollbackFenceGrantKind, grant)
	if err != nil {
		return zero, err
	}
	defer clear(event)
	loaded.state.Progress = progress
	return preparePostgresRollbackGrantCheckpoint(
		loaded,
		ref,
		effect,
		at,
		1,
		postgresRollbackFenceGrantKey(ref.WorkID),
		event,
		guards,
	)
}

func preparePostgresRollbackGrantCheckpoint(
	loaded postgresRollbackSnapshot,
	ref AttemptRef,
	effect change.RollbackEffect,
	at time.Time,
	sequence uint64,
	eventKey string,
	event []byte,
	guards []keyvalue.Condition,
) (PreparedPostgresRollbackFenceGrant, error) {
	var zero PreparedPostgresRollbackFenceGrant
	state, err := encode(postgresRollbackStateKind, loaded.state)
	if err != nil {
		return zero, err
	}
	defer clear(state)
	view := loaded.view
	checkpoint, err := workqueue.PrepareCheckpoint(
		view.Work.Item,
		view.Attempt,
		view.Checkpoint,
		workexecution.Checkpoint{
			AttemptID: ref.AttemptID, Sequence: sequence, RecordedAt: at, Evidence: evidence(event, loaded.state.Progress.Plan),
			StageID: postgresRollbackStageID(view.Work.Task.Task, effect.Step),
		},
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(checkpoint.Mutations)
	transition, err := workqueue.JoinChanges(checkpoint, workqueue.Change{
		Conditions: guards,
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: postgresRollbackStateKey(ref.WorkID), Value: state},
			{Type: keyvalue.MutationPut, Key: eventKey, Value: event},
		},
	})
	if err != nil {
		return zero, err
	}
	if err := validatePostgresRollbackCheckpointBounds(transition.Conditions, transition.Mutations); err != nil {
		return zero, err
	}
	transition.Mutations = keyvalue.CloneMutations(transition.Mutations)
	return PreparedPostgresRollbackFenceGrant{Change: transition, Effect: effect, RecordedAt: at}, nil
}

func openPostgresRollbackFenceGrant(ref AttemptRef, view workqueue.ResumeView, state storedPostgresRollback,
	stateRevision int64, value *keyvalue.KeyValue, revision int64,
) (*storedPostgresRollbackFenceGrant, int64, error) {
	checkpoint := view.Checkpoint
	if state.Progress.Pending == nil {
		if value != nil || checkpoint.Record != nil || checkpoint.Revision != 0 {
			return nil, 0, conflict("ungranted PostgreSQL rollback contains a checkpoint or fence grant")
		}
		return nil, stateRevision, nil
	}
	grant, err := decode[storedPostgresRollbackFenceGrant](
		postgresRollbackFenceGrantKind,
		value,
		postgresRollbackFenceGrantKey(ref.WorkID),
		revision,
	)
	if err != nil || grant.Attempt != ref || grant.Effect != *state.Progress.Pending ||
		grant.Effect.Sequence != 1 || grant.Effect.Step != change.FenceCurrent || grant.LockRevision <= 0 ||
		grant.LockRevision >= stateRevision || value.ModRevision != stateRevision || checkpoint.Revision != stateRevision ||
		checkpoint.Record == nil || checkpoint.Record.Sequence != 1 || checkpoint.Record.AttemptID != ref.AttemptID ||
		checkpoint.Record.StageID != postgresRollbackFenceStageID(view.Work.Task.Task) ||
		checkpoint.Record.Evidence != evidence(
			value.Value,
			state.Progress.Plan,
		) || !checkpoint.Record.RecordedAt.Equal(grant.RecordedAt) {
		return nil, 0, conflict("PostgreSQL rollback fence grant differs from its co-committed native checkpoint")
	}
	return &grant, grant.LockRevision, nil
}

func postgresRollbackFenceStageID(task workexecution.Task) string {
	return postgresRollbackStageID(task, change.FenceCurrent)
}

func postgresRollbackStageID(task workexecution.Task, step change.RollbackStep) string {
	return ids.DeriveAt(ids.KindStep, task.CreatedAt, task.ID, "backing-rollback/"+string(step))
}
