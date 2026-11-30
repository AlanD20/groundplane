package gitreleaserestoration

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/blueprintrelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// Plan is a native compensation assignment and its retained sources.
// The caller still owns separate Start and checkpoint authorization.
type Plan struct {
	Recovery           releaseexecution.RecoveryInput
	PriorConfiguration *runtimeconfiguration.Reference
	Files              []taskmaterialization.Record
	Conditions         []keyvalue.Condition
}

// LoadPlan revalidates all receipts and applied state at the assignment
// revision for the process that owns the attempt.
func (service *Service) LoadPlan(ctx context.Context, view workqueue.ResumeView) (Plan, error) {
	if !view.CurrentExecutor {
		return Plan{}, conflict("Git restoration requires the current Agent assignment")
	}
	return service.loadPlan(ctx, view)
}

// A replaced assignment may only be reconstructed for interruption settlement.
func (service *Service) loadPlan(ctx context.Context, view workqueue.ResumeView) (Plan, error) {
	var empty Plan
	item, attempt := view.Work.Item.Item, view.Attempt.Attempt
	if !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		view.Attempt.Revision <= 0 || view.Attempt.Revision > view.Work.ReadRevision ||
		view.ExecutorRevision > view.Work.ReadRevision || !validAssignment(item, attempt) {
		return empty, conflict("Git restoration requires its exact retained compensation assignment")
	}
	sources, err := service.readSources(ctx, view.Work)
	if err != nil {
		return empty, err
	}
	defer sources.Clear()
	authority, err := etcd.GitReleaseRestorationAuthority(view.Work.Task.Task, sources)
	if err != nil {
		return empty, err
	}
	source := sources.Source.Attempt
	guard, err := service.ledger.GitReleaseRestorationInputCondition(ctx, view.Work, sources)
	if err != nil {
		return empty, err
	}
	payload, err := blueprintrelease.BuildCapturedReleaseInput(sources.Release, attempt)
	if err != nil {
		return empty, err
	}
	artifacts, err := executionplan.OpenReleaseWorkArtifacts(attempt, payload)
	if err != nil {
		return empty, err
	}
	recovery := releaseexecution.RecoveryInput{
		Input:   releaseexecution.Input{Attempt: attempt, Release: payload, Artifacts: artifacts},
		Forward: source, Git: authority,
		Disposition: agentpb.WorkReleaseRecoveryDisposition_WORK_RELEASE_RECOVERY_DISPOSITION_RESTORE_CAPTURED,
	}
	conditions := append(sources.Conditions, guard,
		keyvalue.Condition{Key: workqueue.ItemKey(item.ID), ModRevision: view.Work.Item.Revision},
		keyvalue.Condition{Key: workqueue.AttemptKey(attempt.ID), ModRevision: view.Attempt.Revision},
		keyvalue.Condition{Key: workqueue.ExecutorKey(attempt.Executor), ModRevision: view.ExecutorRevision},
	)
	if attempt.Direction == workexecution.Recovery {
		failure, err := service.ledger.LoadGitReleaseRestorationFailure(
			ctx,
			view.Work,
			attempt.Number-1,
			source,
			*authority,
		)
		if err != nil {
			return empty, err
		}
		recovery.Interruption = &failure.Interruption
		conditions = append(conditions, failure.Conditions...)
	}
	if err := recovery.Validate(); err != nil {
		return empty, err
	}
	return Plan{
		Recovery: recovery, PriorConfiguration: sources.PriorConfiguration,
		Files: sources.RestoreFiles, Conditions: conditions,
	}, nil
}

func validAssignment(item workexecution.Item, attempt workexecution.Attempt) bool {
	if item.Operation != workexecution.ReleaseRestoration || attempt.Executor.Executor != workexecution.Agent ||
		workexecution.ValidateDelivery(item, attempt) != nil {
		return false
	}
	if attempt.Direction == workexecution.Forward {
		return item.AttemptNumber == 1 && item.Cleanup == workexecution.CleanupNone && !item.ForwardRevoked
	}
	return attempt.Direction == workexecution.Recovery && item.AttemptNumber > 1 &&
		item.Cleanup == workexecution.CleanupRunning
}
