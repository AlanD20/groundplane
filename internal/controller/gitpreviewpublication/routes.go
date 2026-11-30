package gitpreviewpublication

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/network"
	corenetwork "github.com/AlanD20/groundplane/internal/core/network"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/routes"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type Target struct {
	HostID     string
	Port       uint16
	Conditions []keyvalue.Condition
}

// CaptureTarget resolves the immutable preset and approved edge Host at a
// fixed revision. It may never consult repository-authored host or port input.
type CaptureTarget func(context.Context, gitpreview.HeadOperation, string, int64) (Target, error)

type RouteCreator interface {
	CreatePreviewRoute(context.Context, corenetwork.CreateRouteRequest, string, network.PreviewRouteAuthority) (
		corenetwork.MutationResponse, error,
	)
}

func (service *Service) EnsureRoute(ctx context.Context, operation gitpreview.HeadOperation, serviceID string,
) (gitpreview.RouteReceipt, error) {
	var empty gitpreview.RouteReceipt
	if !validOperation(operation, serviceID) || len(operation.RouteConditions) == 0 {
		return empty, ownershipConflict()
	}
	owner, err := ReadRouteOwnership(ctx, service.reader, operation.LifecycleKey, 0)
	if err != nil {
		return empty, err
	}
	target, err := service.captureTarget(ctx, operation, serviceID, owner.ReadRevision)
	if err != nil {
		return empty, err
	}
	if !validTarget(target) {
		return empty, ownershipConflict()
	}
	if owner.Revision != 0 {
		if !matchesRouteOwner(operation, serviceID, target, owner.Record) ||
			owner.Record.IdempotencyKey != operation.IdempotencyKey {
			return empty, ownershipConflict()
		}
		return service.routeReceipt(ctx, operation, owner)
	}
	request := corenetwork.CreateRouteRequest{
		EnvironmentID: operation.EnvironmentID, Host: operation.Profile.Hostname, Path: "/",
		Exposure: "public", TargetServiceID: serviceID, TargetPort: target.Port,
	}
	guards := append(slices.Clone(operation.RouteConditions), target.Conditions...)
	_, err = service.routes.CreatePreviewRoute(ctx, request, operation.IdempotencyKey, network.PreviewRouteAuthority{
		Guards: guards,
		Publish: func(task workexecution.Task) (workqueue.Change, error) {
			record := RouteOwnership{
				LifecycleKey: operation.LifecycleKey, Generation: operation.Generation,
				EnvironmentID: operation.EnvironmentID, HostID: target.HostID, RouteID: task.TargetID,
				Hostname: operation.Profile.Hostname, ServiceID: serviceID, Port: target.Port,
				CreateTaskID: task.ID, IdempotencyKey: operation.IdempotencyKey,
			}
			if !validRouteOwnership(record) || !routeTaskMatches(task, operation, record) {
				return workqueue.Change{}, ownershipConflict()
			}
			return putNewOwner(RouteOwnershipKey(operation.LifecycleKey), routeKind, record)
		},
	})
	saved, readErr := ReadRouteOwnership(ctx, service.reader, operation.LifecycleKey, 0)
	if readErr != nil {
		return empty, readErr
	}
	if saved.Revision == 0 {
		if err != nil {
			return empty, err
		}
		return empty, ownershipConflict()
	}
	if !matchesRouteOwner(operation, serviceID, target, saved.Record) ||
		saved.Record.IdempotencyKey != operation.IdempotencyKey {
		return empty, ownershipConflict()
	}
	return service.routeReceipt(ctx, operation, saved)
}

func (service *Service) routeReceipt(ctx context.Context, operation gitpreview.HeadOperation,
	owner keyvalue.Versioned[RouteOwnership],
) (gitpreview.RouteReceipt, error) {
	var empty gitpreview.RouteReceipt
	task, _, err := service.queue.ReadTask(ctx, owner.Record.CreateTaskID, owner.ReadRevision)
	if err != nil {
		return empty, err
	}
	if !routeTaskMatches(task.Task, operation, owner.Record) {
		return empty, ownershipConflict()
	}
	receipt := gitpreview.RouteReceipt{RouteID: owner.Record.RouteID, NativeReceipt: gitpreview.NativeReceipt{
		Status: taskStatus(task.Task),
		Conditions: []keyvalue.Condition{
			{Key: RouteOwnershipKey(operation.LifecycleKey), ModRevision: owner.Revision},
			{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
		},
	}}
	if receipt.Status == gitpreview.NativeCompleted {
		guard, err := service.confirmRoute(ctx, owner.Record, owner.ReadRevision)
		if err != nil {
			return empty, err
		}
		receipt.Conditions = append(receipt.Conditions, guard)
	}
	return receipt, nil
}

func (service *Service) confirmRoute(ctx context.Context, owned RouteOwnership, revision int64,
) (keyvalue.Condition, error) {
	key := routes.RecordKey(owned.RouteID)
	read, err := service.reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return keyvalue.Condition{}, ownershipConflict()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision {
		return keyvalue.Condition{}, ownershipConflict()
	}
	record, err := routes.DecodeRecord(value.Value)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	route := record.Desired
	if record.EnvironmentID != owned.EnvironmentID || route.ID != owned.RouteID || route.Host != owned.Hostname ||
		route.Path != "/" || route.Exposure != "public" || route.TargetServiceID != owned.ServiceID ||
		route.TargetPort != owned.Port {
		return keyvalue.Condition{}, ownershipConflict()
	}
	return keyvalue.Condition{Key: key, ModRevision: value.ModRevision}, nil
}

func validTarget(target Target) bool {
	return ids.Validate(ids.KindHost, target.HostID) == nil && target.Port != 0 && len(target.Conditions) > 0
}

func validOperation(operation gitpreview.HeadOperation, serviceID string) bool {
	return operation.Generation > 0 && lifecycleKeyPattern.MatchString(operation.LifecycleKey) &&
		mutationKeyPattern.MatchString(operation.IdempotencyKey) && len(operation.Conditions) > 0 &&
		dnsname.Valid(operation.Profile.Hostname) &&
		ids.Validate(
			ids.KindEnvironment,
			operation.EnvironmentID,
		) == nil && ids.Validate(ids.KindService, serviceID) == nil
}

func routeTaskMatches(task workexecution.Task, operation gitpreview.HeadOperation, owned RouteOwnership) bool {
	return task.ID == owned.CreateTaskID && task.Action == workexecution.ActionCreate &&
		task.TargetID == owned.RouteID &&
		task.Scope == (workexecution.Scope{
			TenantID: operation.Identity.TenantID, ProjectID: operation.Identity.ProjectID, EnvironmentID: owned.EnvironmentID,
		})
}

func matchesRouteOwner(operation gitpreview.HeadOperation, serviceID string, target Target, owned RouteOwnership) bool {
	return owned.Generation == operation.Generation && owned.EnvironmentID == operation.EnvironmentID &&
		owned.Hostname == operation.Profile.Hostname && owned.ServiceID == serviceID && owned.HostID == target.HostID &&
		owned.Port == target.Port
}

func taskStatus(task workexecution.Task) gitpreview.NativeStatus {
	if task.FinishedAt == nil {
		return gitpreview.NativePending
	}
	if task.Outcome == workexecution.Succeeded {
		return gitpreview.NativeCompleted
	}
	return gitpreview.NativeFailed
}
