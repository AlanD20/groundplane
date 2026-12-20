package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresRollbackEnableOriginalKind = "backing-change-postgres-rollback-enable-original"

type PostgresRollbackEnableOriginalRequest struct {
	VerifyRevision int64                           `json:"verify_revision"`
	Observation    PostgresRollbackOriginalRequest `json:"observation"`
}

type storedPostgresRollbackEnableOriginal struct {
	Attempt    AttemptRef                            `json:"attempt"`
	Effect     change.RollbackEffect                 `json:"effect"`
	Request    PostgresRollbackEnableOriginalRequest `json:"request"`
	RecordedAt time.Time                             `json:"recorded_at"`
}

func postgresRollbackEnableOriginalKey(workID string) string {
	return postgresRollbackStateKey(workID) + "/enable-original-grant"
}

// PrepareDirectPostgresRollbackEnableOriginal can grant exactly one attempt
// to start the original. The Controller must commit the grant with its
// authenticated channel CAS before returning it. Replay allows inspection
// only, even when the Agent lost the original response.
func (repository *Repository) PrepareDirectPostgresRollbackEnableOriginal(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request PostgresRollbackEnableOriginalRequest,
	at time.Time,
) (PreparedPostgresRollbackFenceGrant, error) {
	var zero PreparedPostgresRollbackFenceGrant
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	attempt := view.Attempt.Attempt
	if loaded.original == nil || loaded.receipt == nil || view.Work.Item.Item.Phase != workexecution.Running ||
		attempt.StartedAt == nil ||
		!backupruntime.ValidBackupRuntimeInstant(at) ||
		at.Before(*attempt.StartedAt) ||
		!at.Before(attempt.Deadline) ||
		!at.Before(view.Work.Task.Task.Deadline) {
		return zero, conflict("PostgreSQL rollback original start requires its running verified rollback attempt")
	}
	actions, err := repository.readPostgresRollbackFenceActions(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if actions.DisabledRevision != loaded.receipt.DisabledRevision ||
		actions.ShutdownRevision != loaded.receipt.ShutdownRevision {
		return zero, conflict("PostgreSQL rollback original start requires its committed candidate fence actions")
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, view)
	if err != nil {
		return zero, err
	}
	guards := append(append(loaded.guards, actions.Conditions...), claims...)
	return preparePostgresRollbackEnableGrant(loaded, ref, request, at, guards)
}

func preparePostgresRollbackEnableGrant(
	loaded postgresRollbackSnapshot,
	ref AttemptRef,
	request PostgresRollbackEnableOriginalRequest,
	at time.Time,
	guards []keyvalue.Condition,
) (PreparedPostgresRollbackFenceGrant, error) {
	var zero PreparedPostgresRollbackFenceGrant
	if saved := loaded.enable; saved != nil {
		if saved.Request != request || at.Before(saved.RecordedAt) {
			return zero, conflict("PostgreSQL rollback original start replay changed its approved observation")
		}
		return PreparedPostgresRollbackFenceGrant{Change: workqueue.Change{Conditions: guards},
			Effect: saved.Effect, ReplayRevision: loaded.enableRevision, RecordedAt: saved.RecordedAt}, nil
	}
	if err := validatePostgresRollbackEnableOriginal(request, *loaded.original, loaded.originalRevision, at); err != nil {
		return zero, err
	}
	return preparePostgresRollbackEnableTransition(loaded, ref, request, at, guards)
}

func validatePostgresRollbackEnableOriginal(
	request PostgresRollbackEnableOriginalRequest,
	verified storedPostgresRollbackOriginal,
	verifyRevision int64,
	at time.Time,
) error {
	pair := request.Observation
	exact := verified.Request
	exact.ObservedAt = pair.ObservedAt
	if request.VerifyRevision <= 0 || request.VerifyRevision != verifyRevision || pair != exact ||
		!pair.Original.Storage.Valid() || !pair.Candidate.Storage.Valid() || pair.Original.Storage == pair.Candidate.Storage ||
		!backupruntime.ValidBackupRuntimeInstant(pair.ObservedAt) || !backupruntime.ValidBackupRuntimeInstant(at) ||
		pair.ObservedAt.Before(
			verified.RecordedAt,
		) || pair.ObservedAt.After(at) || at.Sub(pair.ObservedAt) > postgresRollbackPreflightAge {
		return conflict("PostgreSQL rollback original start needs a fresh read of the exact verified stopped pair")
	}
	return nil
}

func preparePostgresRollbackEnableTransition(
	loaded postgresRollbackSnapshot,
	ref AttemptRef,
	request PostgresRollbackEnableOriginalRequest,
	at time.Time,
	guards []keyvalue.Condition,
) (PreparedPostgresRollbackFenceGrant, error) {
	var zero PreparedPostgresRollbackFenceGrant
	progress, err := loaded.state.Progress.Begin(loaded.state.Plan)
	if err != nil {
		return zero, err
	}
	effect := *progress.Pending
	if effect.Sequence != 3 || effect.Step != change.EnableOriginal || effect.After != progress.Receipts[1].Proof {
		return zero, conflict("PostgreSQL rollback original start grant must follow verified original storage")
	}
	event, err := encode(
		postgresRollbackEnableOriginalKind,
		storedPostgresRollbackEnableOriginal{Attempt: ref, Effect: effect,
			Request: request, RecordedAt: at},
	)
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
		4,
		postgresRollbackEnableOriginalKey(ref.WorkID),
		event,
		guards,
	)
}

func openPostgresRollbackEnableOriginal(
	ref AttemptRef,
	view workqueue.ResumeView,
	state storedPostgresRollback,
	verified *storedPostgresRollbackOriginal,
	verifyRevision int64,
	fence, value *keyvalue.KeyValue,
	stateRevision, revision int64,
) (*storedPostgresRollbackEnableOriginal, int64, error) {
	pending := state.Progress.Pending
	committed := len(state.Progress.Receipts) >= 3
	if committed {
		pending = &state.Progress.Receipts[2].Effect
	}
	if pending == nil || pending.Step != change.EnableOriginal {
		if value != nil {
			return nil, 0, conflict("PostgreSQL rollback original start authority has no pending native grant")
		}
		return nil, 0, nil
	}
	if verified == nil || fence == nil || verifyRevision <= fence.ModRevision || value == nil || value.Version != 1 ||
		value.ModRevision <= verifyRevision || value.ModRevision > stateRevision || committed == (value.ModRevision == stateRevision) {
		return nil, 0, conflict("PostgreSQL rollback original start grant differs from its stored progress")
	}
	grant, err := decode[storedPostgresRollbackEnableOriginal](
		postgresRollbackEnableOriginalKind,
		value,
		postgresRollbackEnableOriginalKey(ref.WorkID),
		revision,
	)
	if err != nil || grant.Attempt != ref || grant.Effect != *pending || grant.Effect.Sequence != 3 ||
		grant.Request.Observation.FenceRevision != fence.ModRevision ||
		validatePostgresRollbackEnableOriginal(grant.Request, *verified, verifyRevision, grant.RecordedAt) != nil {
		return nil, 0, conflict("PostgreSQL rollback original start grant has no exact stopped evidence")
	}
	checkpoint := view.Checkpoint
	if !committed &&
		(checkpoint.Record == nil || checkpoint.Revision != stateRevision || checkpoint.Record.AttemptID != ref.AttemptID ||
			checkpoint.Record.Sequence != 4 || checkpoint.Record.Evidence != evidence(value.Value, state.Progress.Plan) ||
			checkpoint.Record.StageID != postgresRollbackStageID(view.Work.Task.Task, change.EnableOriginal) ||
			!checkpoint.Record.RecordedAt.Equal(grant.RecordedAt)) {
		return nil, 0, conflict("PostgreSQL rollback original start grant differs from its co-committed checkpoint")
	}
	return &grant, value.ModRevision, nil
}
