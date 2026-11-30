package environment

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ExpireUnstarted accounts for an assignment whose Start grant was never
// obtained. A forward assignment retains the existing no-effect receipt. An
// expired recovery preserves the original failed forward effect and records
// that cleanup still needs explicit inspection.
func (owner *Work) ExpireUnstarted(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization, at time.Time,
) error {
	guards, err := authorization.Conditions()
	if err != nil {
		return err
	}
	attempt := view.Attempt.Attempt
	if authorization.Identity() != attempt.Executor || !view.CurrentExecutor || !view.ActiveAttempt ||
		attempt.StartedAt != nil || view.Checkpoint.Record != nil || at.Before(attempt.Deadline) ||
		view.Work.Item.Item.Operation != workexecution.Environment {
		return errs.New(
			errs.KindStateConflict,
			"environment deadline settlement requires an expired unstarted assignment",
		)
	}
	if attempt.Direction == workexecution.Forward {
		return owner.rejectBeforeStart(ctx, view)
	}
	if attempt.Direction != workexecution.Recovery {
		return errs.New(errs.KindStateConflict, "environment deadline settlement direction is invalid")
	}
	report := environmentexecution.Result{
		AttemptID:      attempt.ID,
		HelpersAbsent:  false,
		CleanupFailure: "Recovery assignment expired before inspection started",
		ObservedAt:     at,
	}
	proof, result, err := owner.prepareResult(ctx, view, report, at)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(proof.Mutations)
	completion, err := owner.queue.ReadCompletionAt(ctx, view)
	if err != nil {
		return err
	}
	completion.Result, completion.At = result, at
	change, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	committed, err := owner.queue.Commit(ctx, workqueue.Change{Conditions: guards}, proof, change)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return err
	}
	if !committed.Succeeded {
		return errs.New(errs.KindStateConflict, "environment assignment changed before deadline settlement")
	}
	return nil
}
