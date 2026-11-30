package etcd

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReconcileInterruptedGitReleaseRestoration resolves the old same-Host attempt
// without granting an effect to the replacement. Only a proven complete
// recovery can settle its resources. Otherwise explicit Retry retains custody.
func (ledger *ReleaseLedger) ReconcileInterruptedGitReleaseRestoration(ctx context.Context, view workqueue.ResumeView,
	input releaseexecution.RecoveryInput, planConditions []keyvalue.Condition,
	authorization agentregistration.WorkAuthorization, at time.Time,
) error {
	auth, err := authorization.Conditions()
	if err != nil {
		return err
	}
	identity, previous := authorization.Identity(), view.Attempt.Attempt.Executor
	if ledger == nil || ledger.store == nil || input.Git == nil || input.Validate() != nil ||
		!workexecution.IsGitReleaseRestoration(view.Work.Task.Task, view.Work.Item.Item) ||
		!workexecution.SameAssignment(view.Attempt.Attempt, input.Input.Attempt) || !view.ActiveAttempt ||
		view.CurrentExecutor || view.ExecutorRevision <= 0 || len(planConditions) == 0 ||
		identity.HostID != previous.HostID || identity.Generation <= previous.Generation {
		return invalidGitReleaseRestoration("Git restoration interruption requires the exact same-Host replacement")
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return err
	}
	current, err := queue.ReadExecutor(ctx, view.Work.Item.Item.Placement)
	if err != nil {
		return err
	}
	if current.Revision != view.ExecutorRevision || current.Record.Identity != identity {
		return invalidGitReleaseRestoration("Git restoration replacement changed before reconciliation")
	}
	saved, err := releasework.LoadRecovery(ctx, ledger.store, input, view.Work.ReadRevision)
	if err != nil {
		return err
	}
	if saved.Record != nil && saved.Record.Report.Progress.Phase == releaseexecution.RecoveryComplete {
		return ledger.SettleInterruptedGitReleaseRestoration(ctx, view, input, authorization, at)
	}
	request, err := queue.ReadInterruptedAt(ctx, view, workexecution.ReleaseRestoration)
	if err != nil {
		return err
	}
	failure, result, err := releasework.PrepareInterruptedRecoveryFailure(ctx, ledger.store, view, input, at)
	if err != nil {
		return err
	}
	defer keyvalue.ZeroMutationBytes(failure.Mutations)
	request.At, request.Result = at, result
	execution, err := workqueue.PrepareCompletion(request)
	if err != nil {
		return err
	}
	defer keyvalue.ZeroMutationBytes(execution.Mutations)
	committed, err := queue.Commit(ctx, workqueue.Change{Conditions: auth},
		workqueue.Change{Conditions: planConditions}, failure, execution)
	keyvalue.ClearValues(committed.FailureReads)
	if err == nil && !committed.Succeeded {
		return errs.New(errs.KindExecutionWriteContention, "Git restoration changed before interruption was recorded")
	}
	return err
}
