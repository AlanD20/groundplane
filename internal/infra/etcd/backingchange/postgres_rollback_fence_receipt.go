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

const postgresRollbackFenceReceiptKind = "backing-change-postgres-rollback-fence-receipt"

type PostgresRollbackFenceReceiptRequest struct {
	GrantRevision int64                `json:"grant_revision"`
	Original      PostgresFencePresent `json:"original"`
	Candidate     PostgresFencePresent `json:"candidate"`
	ObservedAt    time.Time            `json:"observed_at"`
}

type storedPostgresRollbackFenceReceipt struct {
	Attempt          AttemptRef                          `json:"attempt"`
	Request          PostgresRollbackFenceReceiptRequest `json:"request"`
	DisabledRevision int64                               `json:"disabled_revision"`
	ShutdownRevision int64                               `json:"shutdown_revision"`
	RecordedAt       time.Time                           `json:"recorded_at"`
}

type PreparedPostgresRollbackFenceReceipt struct {
	PreparedReceipt
	Receipt    change.RollbackReceipt
	RecordedAt time.Time
}

func postgresRollbackFenceReceiptKey(workID string) string {
	return postgresRollbackStateKey(workID) + "/fence-current-receipt"
}

// PrepareDirectPostgresRollbackFenceReceipt acknowledges a clean candidate
// shutdown only while the original is still fenced on its retained storage.
// The receipt and native checkpoint advance together under the same CAS.
func (repository *Repository) PrepareDirectPostgresRollbackFenceReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request PostgresRollbackFenceReceiptRequest,
	at time.Time,
) (PreparedPostgresRollbackFenceReceipt, error) {
	var zero PreparedPostgresRollbackFenceReceipt
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.grant == nil || request.GrantRevision != loaded.grantRevision ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running {
		return zero, conflict("PostgreSQL rollback requires its running FenceCurrent grant")
	}
	actions, err := repository.readPostgresRollbackFenceActions(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if err := validatePostgresRollbackFenceReceipt(request, *loaded.grant, actions, at, loaded.view.Attempt.Attempt.Deadline); err != nil {
		return zero, err
	}
	guards := append(loaded.guards, actions.Conditions...)
	if saved := loaded.receipt; saved != nil {
		if saved.Request != request || saved.DisabledRevision != actions.DisabledRevision ||
			saved.ShutdownRevision != actions.ShutdownRevision {
			return zero, conflict("PostgreSQL rollback fence replay differs from the accepted receipt")
		}
		return PreparedPostgresRollbackFenceReceipt{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: loaded.fenceRevision},
			Receipt:    loaded.state.Progress.Receipts[0],
			RecordedAt: saved.RecordedAt,
		}, nil
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, loaded.view)
	if err != nil {
		return zero, err
	}
	return preparePostgresRollbackFenceReceipt(
		loaded,
		ref,
		storedPostgresRollbackFenceReceipt{Attempt: ref, Request: request,
			DisabledRevision: actions.DisabledRevision, ShutdownRevision: actions.ShutdownRevision, RecordedAt: at},
		append(guards, claims...),
	)
}

func validatePostgresRollbackFenceReceipt(
	request PostgresRollbackFenceReceiptRequest,
	grant storedPostgresRollbackFenceGrant,
	actions postgresFenceActions,
	at, deadline time.Time,
) error {
	prior, accepted := request.Original, grant.Preflight.Serving
	candidate := request.Candidate
	if actions.DisabledRevision <= request.GrantRevision || actions.ShutdownRevision <= actions.DisabledRevision ||
		prior != grant.Preflight.Original || !prior.Storage.Valid() || candidate.ContainerID != accepted.Prepared.ContainerID ||
		!candidate.StartedAt.Equal(
			accepted.StartedAt,
		) || candidate.Status != "exited" || !candidate.RestartDisabled || candidate.ExitCode != 0 ||
		candidate.Storage != (change.PostgresStorageIdentity{Device: accepted.Prepared.DataDevice, Inode: accepted.Prepared.DataInode}) ||
		!candidate.Storage.Valid() || candidate.Storage == prior.Storage || !backupruntime.ValidBackupRuntimeInstant(candidate.FinishedAt) ||
		candidate.FinishedAt.Before(
			grant.RecordedAt,
		) || candidate.FinishedAt.Before(accepted.StartedAt) || candidate.FinishedAt.After(request.ObservedAt) ||
		!backupruntime.ValidBackupRuntimeInstant(
			request.ObservedAt,
		) || request.ObservedAt.After(at) || !request.ObservedAt.Before(deadline) ||
		!backupruntime.ValidBackupRuntimeInstant(at) {
		return conflict("PostgreSQL rollback requires exact clean shutdown and continued predecessor fencing")
	}
	return nil
}

func preparePostgresRollbackFenceReceipt(loaded postgresRollbackSnapshot, ref AttemptRef,
	saved storedPostgresRollbackFenceReceipt, guards []keyvalue.Condition,
) (PreparedPostgresRollbackFenceReceipt, error) {
	var zero PreparedPostgresRollbackFenceReceipt
	event, err := encode(postgresRollbackFenceReceiptKind, saved)
	if err != nil {
		return zero, err
	}
	defer clear(event)
	return preparePostgresRollbackCheckpoint(loaded, ref, loaded.grant.Effect, saved.RecordedAt, 2,
		postgresRollbackFenceReceiptKey(ref.WorkID), event, guards)
}

func preparePostgresRollbackCheckpoint(loaded postgresRollbackSnapshot, ref AttemptRef, effect change.RollbackEffect,
	at time.Time, sequence uint64, eventKey string, event []byte, guards []keyvalue.Condition,
) (PreparedPostgresRollbackFenceReceipt, error) {
	var zero PreparedPostgresRollbackFenceReceipt
	receipt := change.RollbackReceipt{
		Effect:   effect,
		Observed: effect.Target,
		Proof:    evidence(event, loaded.state.Progress.Plan),
	}
	var err error
	loaded.state.Progress, err = loaded.state.Progress.Acknowledge(loaded.state.Plan, receipt)
	if err != nil {
		return zero, err
	}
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
			AttemptID: ref.AttemptID, Sequence: sequence, RecordedAt: at, Evidence: receipt.Proof,
			StageID: postgresRollbackStageID(view.Work.Task.Task, effect.Step),
		},
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(checkpoint.Mutations)
	prepared, err := workqueue.JoinChanges(
		checkpoint,
		workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: postgresRollbackStateKey(ref.WorkID), Value: state},
			{Type: keyvalue.MutationPut, Key: eventKey, Value: event},
		}},
	)
	if err != nil {
		return zero, err
	}
	if err := validatePostgresRollbackCheckpointBounds(prepared.Conditions, prepared.Mutations); err != nil {
		return zero, err
	}
	prepared.Mutations = keyvalue.CloneMutations(prepared.Mutations)
	return PreparedPostgresRollbackFenceReceipt{
		PreparedReceipt: PreparedReceipt{Change: prepared},
		Receipt:         receipt,
		RecordedAt:      at,
	}, nil
}

func openPostgresRollbackFenceState(ref AttemptRef, view workqueue.ResumeView, state storedPostgresRollback,
	stateRevision int64, grantValue, receiptValue *keyvalue.KeyValue, revision int64,
) (*storedPostgresRollbackFenceGrant, *storedPostgresRollbackFenceReceipt, int64, error) {
	if len(state.Progress.Receipts) == 0 {
		if receiptValue != nil {
			return nil, nil, 0, conflict("PostgreSQL rollback has a fence receipt without recorded progress")
		}
		grant, lockRevision, err := openPostgresRollbackFenceGrant(
			ref,
			view,
			state,
			stateRevision,
			grantValue,
			revision,
		)
		return grant, nil, lockRevision, err
	}
	if state.Progress.Pending != nil &&
		(len(state.Progress.Receipts) != 2 || state.Progress.Pending.Step != change.EnableOriginal) {
		return nil, nil, 0, conflict("PostgreSQL rollback has advanced beyond its candidate fence receipt")
	}
	native := state.Progress.Receipts[0]
	grantKey, receiptKey := postgresRollbackFenceGrantKey(ref.WorkID), postgresRollbackFenceReceiptKey(ref.WorkID)
	grant, err := decode[storedPostgresRollbackFenceGrant](
		postgresRollbackFenceGrantKind,
		grantValue,
		grantKey,
		revision,
	)
	if err != nil || grant.Attempt != ref || grant.Effect != native.Effect ||
		grant.Effect.Step != change.FenceCurrent ||
		grant.LockRevision <= 0 ||
		grant.LockRevision >= grantValue.ModRevision ||
		grantValue.Version != 1 {
		return nil, nil, 0, conflict("PostgreSQL rollback committed fence has no exact grant")
	}
	saved, err := decode[storedPostgresRollbackFenceReceipt](
		postgresRollbackFenceReceiptKind,
		receiptValue,
		receiptKey,
		revision,
	)
	checkpoint := view.Checkpoint
	if err != nil || saved.Attempt != ref || saved.Request.GrantRevision != grantValue.ModRevision ||
		receiptValue.Version != 1 || saved.ShutdownRevision >= receiptValue.ModRevision ||
		native.Proof != evidence(receiptValue.Value, state.Progress.Plan) {
		return nil, nil, 0, conflict("PostgreSQL rollback committed fence differs from its stored native proof")
	}
	if len(state.Progress.Receipts) == 1 &&
		(receiptValue.ModRevision != stateRevision || checkpoint.Record == nil || checkpoint.Revision != stateRevision ||
			checkpoint.Record.AttemptID != ref.AttemptID || checkpoint.Record.Sequence != 2 || checkpoint.Record.Evidence != native.Proof ||
			checkpoint.Record.StageID != postgresRollbackFenceStageID(view.Work.Task.Task) || !checkpoint.Record.RecordedAt.Equal(saved.RecordedAt)) {
		return nil, nil, 0, conflict("PostgreSQL rollback committed fence differs from its stored native checkpoint")
	}
	return &grant, &saved, grant.LockRevision, nil
}
