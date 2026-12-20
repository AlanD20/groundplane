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

const postgresRollbackRestartActionKind = "backing-change-postgres-rollback-restart-action"
const postgresRollbackRestartReceiptKind = "backing-change-postgres-rollback-restart-receipt"

type PostgresRollbackRestartAction struct {
	ServingRevision int64                          `json:"serving_revision"`
	Original        PostgresRollbackStartedRuntime `json:"original"`
	Candidate       PostgresFencePresent           `json:"candidate"`
	Policy          change.RestartPolicy           `json:"policy"`
}

type storedPostgresRollbackRestartAction struct {
	Attempt    AttemptRef                    `json:"attempt"`
	Action     PostgresRollbackRestartAction `json:"action"`
	RecordedAt time.Time                     `json:"recorded_at"`
}

type PostgresRollbackRestartReport struct {
	ActionRevision int64                         `json:"action_revision"`
	Action         PostgresRollbackRestartAction `json:"action"`
	ObservedAt     time.Time                     `json:"observed_at"`
}

type storedPostgresRollbackRestartReceipt struct {
	Attempt    AttemptRef                    `json:"attempt"`
	Report     PostgresRollbackRestartReport `json:"report"`
	RecordedAt time.Time                     `json:"recorded_at"`
}

type postgresRollbackRestartAuthority struct {
	action          *storedPostgresRollbackRestartAction
	actionRevision  int64
	receipt         *storedPostgresRollbackRestartReceipt
	receiptRevision int64
	conditions      []keyvalue.Condition
}

type PreparedPostgresRollbackRestartAction struct {
	Change         workqueue.Change
	ReplayRevision int64
	RecordedAt     time.Time
}

func postgresRollbackRestartActionKey(workID string) string {
	return postgresRollbackStateKey(workID) + "/restart-policy-action"
}

func postgresRollbackRestartReceiptKey(workID string) string {
	return postgresRollbackStateKey(workID) + "/restart-policy-receipt"
}

// PrepareDirectPostgresRollbackRestartAction authorizes one Docker policy
// update on the exact proved primary. A replay permits readback only.
func (repository *Repository) PrepareDirectPostgresRollbackRestartAction(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	action PostgresRollbackRestartAction,
	at time.Time,
) (PreparedPostgresRollbackRestartAction, error) {
	var zero PreparedPostgresRollbackRestartAction
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if err := validatePostgresRollbackRestartStage(loaded, action, at); err != nil {
		return zero, err
	}
	authority, err := repository.readPostgresRollbackRestartAuthority(ctx, loaded, ref)
	if err != nil {
		return zero, err
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, loaded.view)
	if err != nil {
		return zero, err
	}
	prepared := workqueue.Change{Conditions: append(append(loaded.guards, authority.conditions...), claims...)}
	if authority.action != nil {
		return PreparedPostgresRollbackRestartAction{Change: prepared, ReplayRevision: authority.actionRevision,
			RecordedAt: authority.action.RecordedAt}, nil
	}
	raw, err := encode(
		postgresRollbackRestartActionKind,
		storedPostgresRollbackRestartAction{Attempt: ref, Action: action, RecordedAt: at},
	)
	if err != nil {
		return zero, err
	}
	prepared.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresRollbackRestartActionKey(ref.WorkID), Value: raw},
	}
	return PreparedPostgresRollbackRestartAction{Change: prepared, RecordedAt: at}, nil
}

func (repository *Repository) PrepareDirectPostgresRollbackRestartReport(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	report PostgresRollbackRestartReport,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if err := validatePostgresRollbackRestartStage(loaded, report.Action, at); err != nil {
		return zero, err
	}
	authority, err := repository.readPostgresRollbackRestartAuthority(ctx, loaded, ref)
	if err != nil {
		return zero, err
	}
	if authority.action == nil || report.ActionRevision != authority.actionRevision ||
		!validPostgresRollbackRestartObservation(loaded, report, at) {
		return zero, conflict(
			"PostgreSQL rollback restart policy report requires its exact committed action and fresh readback",
		)
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, loaded.view)
	if err != nil {
		return zero, err
	}
	prepared := workqueue.Change{Conditions: append(append(loaded.guards, authority.conditions...), claims...)}
	if saved := authority.receipt; saved != nil {
		if saved.Report != report {
			return zero, conflict("PostgreSQL rollback restart policy replay differs from the accepted report")
		}
		return PreparedReceipt{Change: prepared, ReplayRevision: authority.receiptRevision}, nil
	}
	if at.Sub(report.ObservedAt) > postgresRollbackPreflightAge {
		return zero, conflict("PostgreSQL rollback restart policy readback has expired")
	}
	value, err := encode(
		postgresRollbackRestartReceiptKind,
		storedPostgresRollbackRestartReceipt{Attempt: ref, Report: report, RecordedAt: at},
	)
	if err != nil {
		return zero, err
	}
	prepared.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresRollbackRestartReceiptKey(ref.WorkID), Value: value},
	}
	return PreparedReceipt{Change: prepared}, nil
}

func validatePostgresRollbackRestartStage(
	loaded postgresRollbackSnapshot,
	action PostgresRollbackRestartAction,
	at time.Time,
) error {
	view := loaded.view
	if loaded.serving == nil || !postgresRollbackRestartRequired(loaded.source.OriginalRuntime.Target.RestartPolicy) ||
		action != postgresRollbackExpectedRestartAction(loaded) || view.Work.Item.Item.Phase != workexecution.Running ||
		!backupruntime.ValidBackupRuntimeInstant(at) || at.Before(loaded.serving.RecordedAt) ||
		!at.Before(view.Attempt.Attempt.Deadline) || !at.Before(view.Work.Task.Task.Deadline) {
		return conflict("PostgreSQL rollback restart policy must match its exact verified original and running attempt")
	}
	return nil
}

func postgresRollbackExpectedRestartAction(loaded postgresRollbackSnapshot) PostgresRollbackRestartAction {
	return PostgresRollbackRestartAction{
		ServingRevision: loaded.servingRevision,
		Original:        loaded.serving.Request.Original,
		Candidate:       loaded.serving.Request.Candidate,
		Policy:          loaded.source.OriginalRuntime.Target.RestartPolicy,
	}
}

func postgresRollbackRestartRequired(policy change.RestartPolicy) bool {
	return policy.Name != "" && policy.Name != "no"
}

func validPostgresRollbackRestartObservation(
	loaded postgresRollbackSnapshot,
	report PostgresRollbackRestartReport,
	at time.Time,
) bool {
	return backupruntime.ValidBackupRuntimeInstant(at) && backupruntime.ValidBackupRuntimeInstant(report.ObservedAt) &&
		!report.ObservedAt.Before(loaded.serving.Request.ObservedAt) && !report.ObservedAt.After(at) &&
		report.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline)
}

func (repository *Repository) postgresRollbackRestartPublicationGuards(
	ctx context.Context,
	loaded postgresRollbackSnapshot,
	ref AttemptRef,
) ([]keyvalue.Condition, error) {
	authority, err := repository.readPostgresRollbackRestartAuthority(ctx, loaded, ref)
	if err != nil {
		return nil, err
	}
	if postgresRollbackRestartRequired(loaded.source.OriginalRuntime.Target.RestartPolicy) && authority.receipt == nil {
		return nil, conflict(
			"PostgreSQL rollback settlement requires the original automatic restart policy to be verified",
		)
	}
	return authority.conditions, nil
}

func (repository *Repository) readPostgresRollbackRestartAuthority(ctx context.Context, loaded postgresRollbackSnapshot,
	ref AttemptRef,
) (postgresRollbackRestartAuthority, error) {
	var zero postgresRollbackRestartAuthority
	actionKey, receiptKey := postgresRollbackRestartActionKey(ref.WorkID), postgresRollbackRestartReceiptKey(ref.WorkID)
	revision := loaded.view.Work.ReadRevision
	values, err := repository.readExact(ctx, revision, actionKey, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	result := postgresRollbackRestartAuthority{
		actionRevision:  rollbackOptionalRevision(values[0]),
		receiptRevision: rollbackOptionalRevision(values[1]),
	}
	result.conditions = []keyvalue.Condition{
		{Key: actionKey, ModRevision: result.actionRevision},
		{Key: receiptKey, ModRevision: result.receiptRevision},
	}
	if values[0] == nil && values[1] == nil {
		return result, nil
	}
	action, err := decode[storedPostgresRollbackRestartAction](
		postgresRollbackRestartActionKind,
		values[0],
		actionKey,
		revision,
	)
	if err != nil || values[0].Version != 1 || action.Attempt != ref ||
		result.actionRevision <= loaded.servingRevision ||
		validatePostgresRollbackRestartStage(loaded, action.Action, action.RecordedAt) != nil {
		return zero, conflict("PostgreSQL rollback restart policy lost its exact original admission")
	}
	result.action = &action
	if values[1] != nil {
		accepted, err := decode[storedPostgresRollbackRestartReceipt](
			postgresRollbackRestartReceiptKind,
			values[1],
			receiptKey,
			revision,
		)
		if err != nil || values[1].Version != 1 || accepted.Attempt != ref ||
			result.receiptRevision <= result.actionRevision ||
			accepted.Report.Action != action.Action ||
			accepted.Report.ActionRevision != result.actionRevision ||
			accepted.RecordedAt.Before(action.RecordedAt) ||
			!validPostgresRollbackRestartObservation(loaded, accepted.Report, accepted.RecordedAt) {
			return zero, conflict("PostgreSQL rollback restart policy readback differs from its accepted action")
		}
		result.receipt = &accepted
	}
	return result, nil
}
