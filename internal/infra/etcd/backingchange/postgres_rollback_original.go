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

const postgresRollbackOriginalKind = "backing-change-postgres-rollback-original"

type PostgresRollbackOriginalRequest struct {
	FenceRevision          int64                `json:"fence_revision"`
	Original               PostgresFencePresent `json:"original"`
	Candidate              PostgresFencePresent `json:"candidate"`
	OriginalImageID        string               `json:"original_image_id"`
	OriginalArtifactSHA256 string               `json:"original_artifact_sha256"`
	ObservedAt             time.Time            `json:"observed_at"`
}

type storedPostgresRollbackOriginal struct {
	Attempt    AttemptRef                      `json:"attempt"`
	Request    PostgresRollbackOriginalRequest `json:"request"`
	RecordedAt time.Time                       `json:"recorded_at"`
}

func postgresRollbackOriginalKey(workID string) string {
	return postgresRollbackStateKey(workID) + "/verified-original"
}

// PrepareDirectPostgresRollbackOriginal records a read-only observation after
// FenceCurrent. It binds the retained runtime and reviewed configuration to
// the same two stopped containers before the original can receive start authority.
func (repository *Repository) PrepareDirectPostgresRollbackOriginal(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresRollbackOriginalRequest, at time.Time,
) (PreparedPostgresRollbackFenceReceipt, error) {
	var zero PreparedPostgresRollbackFenceReceipt
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.receipt == nil || loaded.view.Work.Item.Item.Phase != workexecution.Running ||
		request.FenceRevision != loaded.fenceRevision {
		return zero, conflict("PostgreSQL rollback original verification requires its exact committed candidate fence")
	}
	actions, err := repository.readPostgresRollbackFenceActions(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if actions.DisabledRevision != loaded.receipt.DisabledRevision ||
		actions.ShutdownRevision != loaded.receipt.ShutdownRevision {
		return zero, conflict("PostgreSQL rollback original verification requires the original candidate fence actions")
	}
	guards := append(loaded.guards, actions.Conditions...)
	if saved := loaded.original; saved != nil {
		if saved.Request != request {
			return zero, conflict(
				"PostgreSQL rollback original verification was already recorded with different evidence",
			)
		}
		return PreparedPostgresRollbackFenceReceipt{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: loaded.originalRevision},
			Receipt:    loaded.state.Progress.Receipts[1],
			RecordedAt: saved.RecordedAt,
		}, nil
	}
	deadline := loaded.view.Attempt.Attempt.Deadline
	if err := validatePostgresRollbackOriginal(request, loaded.source, loaded.receipt.Request, loaded.receipt.RecordedAt, at); err != nil {
		return zero, err
	}
	if at.Sub(request.ObservedAt) > postgresRollbackPreflightAge || !at.Before(deadline) ||
		!at.Before(loaded.view.Work.Task.Task.Deadline) {
		return zero, conflict(
			"PostgreSQL rollback original verification needs a fresh observation during the running attempt",
		)
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, loaded.view)
	if err != nil {
		return zero, err
	}
	return preparePostgresRollbackOriginal(
		loaded,
		ref,
		storedPostgresRollbackOriginal{Attempt: ref, Request: request, RecordedAt: at},
		append(guards, claims...),
	)
}

func validatePostgresRollbackOriginal(request PostgresRollbackOriginalRequest, source PostgresRollbackSource,
	fence PostgresRollbackFenceReceiptRequest, fencedAt, at time.Time,
) error {
	if request.Original != fence.Original || request.Candidate != fence.Candidate ||
		request.Original != source.OriginalFence ||
		request.OriginalImageID != source.OriginalRuntime.Target.ImageID ||
		request.OriginalImageID == "" ||
		request.OriginalArtifactSHA256 != source.OriginalRuntime.AppliedArtifactSHA256 ||
		request.OriginalArtifactSHA256 == "" ||
		!backupruntime.ValidBackupRuntimeInstant(request.ObservedAt) ||
		!backupruntime.ValidBackupRuntimeInstant(at) ||
		request.ObservedAt.Before(fencedAt) ||
		request.ObservedAt.After(at) {
		return conflict(
			"PostgreSQL rollback original verification differs from the retained image, configuration or fence",
		)
	}
	return nil
}

func preparePostgresRollbackOriginal(loaded postgresRollbackSnapshot, ref AttemptRef,
	saved storedPostgresRollbackOriginal, guards []keyvalue.Condition,
) (PreparedPostgresRollbackFenceReceipt, error) {
	progress, err := loaded.state.Progress.Begin(loaded.state.Plan)
	if err != nil {
		return PreparedPostgresRollbackFenceReceipt{}, err
	}
	effect := *progress.Pending
	if effect.Step != change.VerifyOriginal || effect.Sequence != 2 || effect.After != progress.Receipts[0].Proof {
		return PreparedPostgresRollbackFenceReceipt{}, conflict(
			"PostgreSQL rollback original verification must follow its candidate fence",
		)
	}
	event, err := encode(postgresRollbackOriginalKind, saved)
	if err != nil {
		return PreparedPostgresRollbackFenceReceipt{}, err
	}
	defer clear(event)
	loaded.state.Progress = progress
	return preparePostgresRollbackCheckpoint(
		loaded,
		ref,
		effect,
		saved.RecordedAt,
		3,
		postgresRollbackOriginalKey(ref.WorkID),
		event,
		guards,
	)
}

func openPostgresRollbackOriginal(
	ref AttemptRef,
	view workqueue.ResumeView,
	state storedPostgresRollback,
	source PostgresRollbackSource,
	stateRevision int64,
	fence, value *keyvalue.KeyValue,
	revision int64,
) (*storedPostgresRollbackOriginal, int64, error) {
	if len(state.Progress.Receipts) < 2 && value == nil {
		return nil, 0, nil
	}
	latest := len(state.Progress.Receipts) == 2 && state.Progress.Pending == nil
	if len(state.Progress.Receipts) < 2 || fence == nil || value == nil || value.Version != 1 ||
		fence.ModRevision >= value.ModRevision || value.ModRevision > stateRevision ||
		latest != (value.ModRevision == stateRevision) {
		return nil, 0, conflict("PostgreSQL rollback original verification differs from its stored progress")
	}
	key := postgresRollbackOriginalKey(ref.WorkID)
	saved, err := decode[storedPostgresRollbackOriginal](postgresRollbackOriginalKind, value, key, revision)
	if err != nil || saved.Attempt != ref || saved.Request.FenceRevision != fence.ModRevision {
		return nil, 0, conflict("PostgreSQL rollback original verification has no exact fence authority")
	}
	fenced, err := decode[storedPostgresRollbackFenceReceipt](
		postgresRollbackFenceReceiptKind,
		fence,
		postgresRollbackFenceReceiptKey(ref.WorkID),
		revision,
	)
	if err != nil {
		return nil, 0, err
	}
	if err := validatePostgresRollbackOriginal(saved.Request, source, fenced.Request, fenced.RecordedAt, saved.RecordedAt); err != nil {
		return nil, 0, err
	}
	proof, checkpoint := state.Progress.Receipts[1], view.Checkpoint
	if proof.Effect.Step != change.VerifyOriginal || proof.Proof != evidence(value.Value, state.Progress.Plan) {
		return nil, 0, conflict("PostgreSQL rollback original verification differs from its stored receipt")
	}
	if latest && (checkpoint.Record == nil ||
		checkpoint.Revision != stateRevision || checkpoint.Record.AttemptID != ref.AttemptID || checkpoint.Record.Sequence != 3 ||
		checkpoint.Record.Evidence != proof.Proof || checkpoint.Record.StageID != postgresRollbackStageID(view.Work.Task.Task, change.VerifyOriginal) ||
		!checkpoint.Record.RecordedAt.Equal(saved.RecordedAt)) {
		return nil, 0, conflict("PostgreSQL rollback original verification differs from its co-committed checkpoint")
	}
	return &saved, value.ModRevision, nil
}
