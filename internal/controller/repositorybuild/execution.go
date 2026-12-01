package repositorybuild

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Executor owns source staging, bounded build effects, and verified image
// publication. Reconcile accounts for resources without starting a new build.
type Executor interface {
	Check(context.Context, gitdelivery.Binding) error
	Platform(context.Context, gitdelivery.Placement) (string, error)
	Build(context.Context, gitdelivery.ManagedBuildInput, workexecution.Attempt) (string, error)
	Reconcile(context.Context, gitdelivery.ManagedBuildInput, workexecution.Attempt) error
}

func (service *Service) Platform(ctx context.Context, placement gitdelivery.Placement) (string, error) {
	return service.builder.Platform(ctx, placement)
}

var _ gitdelivery.ManagedBuilds = (*Service)(nil)

func (service *Service) Check(ctx context.Context, binding gitdelivery.Binding) error {
	return service.builder.Check(ctx, binding)
}

func (service *Service) Execute(ctx context.Context, delivery workqueue.Delivery) error {
	attempt := delivery.Attempt.Attempt
	if attempt.Direction == workexecution.Recovery {
		return service.Reconcile(ctx, delivery)
	}
	if attempt.StartedAt == nil || delivery.Item.Item.ActiveAttemptID != attempt.ID {
		return errs.New(errs.KindStateConflict, "repository Build requires a durable start")
	}
	input, _, err := service.loadCapture(ctx, delivery.Item.Item, 0)
	if err != nil {
		return err
	}
	if _, err := service.delivery.AuthorizeManagedBuild(ctx, input, attempt.TaskID); err != nil {
		return service.saveExecution(ctx, attempt, "", true, err)
	}
	digest, buildErr := service.builder.Build(ctx, input, attempt)
	if buildErr == nil && !imageDigestValid(digest) {
		buildErr = errs.New(errs.KindStateConflict, "repository Build did not produce a verified image digest")
	}
	if buildErr == nil {
		return service.saveExecution(ctx, attempt, digest, true, nil)
	}
	recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	cleanupErr := service.builder.Reconcile(recovery, input, attempt)
	return service.saveExecution(
		ctx,
		attempt,
		"",
		cleanupErr == nil,
		errs.WrapJoined(errs.KindInternal, buildErr, cleanupErr),
	)
}

func (service *Service) Reconcile(ctx context.Context, delivery workqueue.Delivery) error {
	attempt := delivery.Attempt.Attempt
	view, err := service.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
	if err != nil {
		return err
	}
	if !view.ActiveAttempt || view.Attempt.Attempt.FinishedAt != nil {
		return errs.New(errs.KindStateConflict, "repository Build reconciliation lost its attempt")
	}
	saved, _, err := service.loadResult(ctx, attempt, view.Work.ReadRevision)
	if err != nil {
		return err
	}
	if saved.matches(attempt) && saved.Cleaned {
		return nil
	}
	input, _, err := service.loadCapture(ctx, view.Work.Item.Item, view.Work.ReadRevision)
	if err != nil {
		return err
	}
	cleanupAttempt := attempt
	if attempt.Direction == workexecution.Recovery {
		if attempt.Number <= 1 {
			return errs.New(errs.KindStateConflict, "repository Build cleanup has no forward attempt")
		}
		_, original, err := service.queue.ReadAttempt(
			ctx,
			attempt.TaskID,
			attempt.WorkItemID,
			1,
			view.Work.ReadRevision,
		)
		if err != nil {
			return err
		}
		cleanupAttempt = original.Attempt
	}
	cleanupErr := service.builder.Reconcile(ctx, input, cleanupAttempt)
	return service.saveExecution(ctx, attempt, "", cleanupErr == nil, cleanupErr)
}

func (service *Service) RejectUnstarted(ctx context.Context, delivery workqueue.Delivery) error {
	attempt := delivery.Attempt.Attempt
	if attempt.StartedAt != nil {
		return errs.New(errs.KindStateConflict, "started repository Build requires reconciliation")
	}
	return service.saveExecution(ctx, attempt, "", attempt.Direction == workexecution.Forward, nil)
}

func (service *Service) saveExecution(ctx context.Context, attempt workexecution.Attempt, digest string,
	cleaned bool, executionErr error,
) error {
	saving, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := service.recordResult(saving, attempt, digest, cleaned); err != nil {
		return err
	}
	return executionErr
}
