package repositorybuild

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) loadCapture(
	ctx context.Context,
	item workexecution.Item,
	at int64,
) (gitdelivery.ManagedBuildInput, keyvalue.Condition, error) {
	if item.Operation != workexecution.RepositoryBuild || item.Input == nil ||
		item.Placement != (workexecution.Placement{Executor: workexecution.Controller}) {
		return gitdelivery.ManagedBuildInput{}, keyvalue.Condition{}, errs.New(
			errs.KindStateConflict,
			"invalid repository Build Work",
		)
	}
	key := captureKey(item.ID)
	record, err := service.readRecord(ctx, key, at)
	if err != nil {
		return gitdelivery.ManagedBuildInput{}, keyvalue.Condition{}, err
	}
	defer clear(record.Value)
	input, err := recordcodec.Decode[gitdelivery.ManagedBuildInput](record.Value, captureKind)
	if err != nil {
		return gitdelivery.ManagedBuildInput{}, keyvalue.Condition{}, err
	}
	digest, err := fingerprint(input)
	if err != nil || digest != item.Input.SHA256 || input.Binding.ServiceID != item.TargetID {
		return gitdelivery.ManagedBuildInput{}, keyvalue.Condition{}, errs.New(
			errs.KindStateConflict,
			"repository Build input changed",
		)
	}
	return input, keyvalue.Condition{Key: key, ModRevision: record.ModRevision}, nil
}

func (service *Service) Admit(
	ctx context.Context,
	assignment workqueue.Assignment,
	at time.Time,
) (workdispatch.Decision, error) {
	item := assignment.Item.Item
	input, capture, err := service.loadCapture(ctx, item, assignment.ReadRevision)
	if err != nil {
		return workdispatch.Decision{}, err
	}
	if !at.Before(item.Deadline) {
		if assignment.Direction == workexecution.Recovery {
			change, err := workqueue.PrepareCleanupRetryExpiry(assignment.Task, assignment.Item, at)
			change.Conditions = append(change.Conditions, capture)
			return workdispatch.Decision{Disposition: workdispatch.NeedsAttention, Change: change}, err
		}
		change, err := rejectBeforeAssignment(assignment.Task, assignment.Item, capture, workexecution.Failed, at)
		return workdispatch.Decision{Disposition: workdispatch.Settle, Change: change}, err
	}
	conditions := []keyvalue.Condition{capture}
	if assignment.Direction == workexecution.Forward {
		current, err := service.delivery.AuthorizeManagedBuild(ctx, input, item.TaskID)
		if errs.IsNotFound(err) || forbiddenBuild(err) {
			change, err := rejectBeforeAssignment(
				assignment.Task,
				assignment.Item,
				capture,
				workexecution.Superseded,
				at,
			)
			return workdispatch.Decision{Disposition: workdispatch.Settle, Change: change}, err
		}
		if err != nil {
			return workdispatch.Decision{}, err
		}
		conditions = append(conditions, current...)
	}
	return workdispatch.Decision{
		Disposition: workdispatch.Dispatch, Deadline: item.Deadline,
		Change: workqueue.Change{Conditions: conditions},
	}, nil
}

func forbiddenBuild(err error) bool {
	kind, _ := errs.KindOf(err)
	return kind == errs.KindRequestForbidden || kind == errs.KindScopeUnauthorized
}

func rejectBeforeAssignment(task workqueue.TaskSnapshot, item workqueue.ItemSnapshot, capture keyvalue.Condition,
	outcome workexecution.Outcome, at time.Time,
) (workqueue.Change, error) {
	change, err := workqueue.PrepareUnstartedSettlement(task, item, workexecution.Completion{
		Outcome: outcome, EffectsSettled: true, Evidence: *item.Item.Input,
	}, at)
	change.Conditions = append(change.Conditions, capture)
	return change, err
}

func (service *Service) Stop(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	item workqueue.ItemSnapshot,
	at time.Time,
) (workqueue.Change, error) {
	if task.Task.Stop == nil {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "repository Build has no stop request")
	}
	if item.Item.AttemptNumber != 0 {
		return workqueue.PrepareRevocation(task, item, task.Task.Stop.Outcome, at)
	}
	_, capture, err := service.loadCapture(ctx, item.Item, 0)
	if err != nil {
		return workqueue.Change{}, err
	}
	return rejectBeforeAssignment(task, item, capture, task.Task.Stop.Outcome, at)
}

func (service *Service) AuthorizeStart(ctx context.Context, delivery workqueue.Delivery) (workqueue.Change, error) {
	item, attempt := delivery.Item.Item, delivery.Attempt.Attempt
	if workexecution.ValidateDelivery(item, attempt) != nil || item.ActiveAttemptID != attempt.ID ||
		attempt.Executor.Executor != workexecution.Controller || attempt.FinishedAt != nil {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "repository Build is outside its assigned attempt")
	}
	input, capture, err := service.loadCapture(ctx, item, 0)
	if err != nil {
		return workqueue.Change{}, err
	}
	change := workqueue.Change{Conditions: []keyvalue.Condition{capture}}
	if attempt.Direction == workexecution.Forward {
		guards, err := service.delivery.AuthorizeManagedBuild(ctx, input, attempt.TaskID)
		if err != nil {
			return workqueue.Change{}, err
		}
		change.Conditions = append(change.Conditions, guards...)
	}
	return change, nil
}
