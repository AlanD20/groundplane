package gitpreviewpublication

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Ingress interface {
	ReviewPreviewHostname(context.Context, publicingress.PreviewHostname, int64) (publicingress.Preview, error)
}

type IngressState interface {
	ReadAt(context.Context, string, int64) (storage.State, error)
}

// ApplyReviewed is the ordinary reviewed Host ingress Task entrypoint with
// comparisons retained through authorization and an atomic ownership write.
type ApplyReviewed func(context.Context, string, int64, api.PublicIngressApplyRequest, string,
	[]keyvalue.Condition, []keyvalue.Condition, func(storage.Publication) (workqueue.Change, error),
) (idempotency.IdempotencyResponse, error)

type Service struct {
	reader        Reader
	queue         *workqueue.Repository
	routes        RouteCreator
	captureTarget CaptureTarget
	ingress       Ingress
	edge          IngressState
	apply         ApplyReviewed
}

func New(reader Reader, queue *workqueue.Repository, routes RouteCreator, capture CaptureTarget,
	ingress Ingress, edgeState IngressState, apply ApplyReviewed,
) (*Service, error) {
	if reader == nil || queue == nil || routes == nil || capture == nil || ingress == nil ||
		edgeState == nil || apply == nil {
		return nil, errs.New(errs.KindInternal, "native preview publication authority is incomplete")
	}
	return &Service{reader: reader, queue: queue, routes: routes, captureTarget: capture,
		ingress: ingress, edge: edgeState, apply: apply}, nil
}

func (service *Service) PublishHostname(ctx context.Context, operation gitpreview.HeadOperation,
	release gitpreview.ReleaseReceipt, routeID string,
) (gitpreview.NativeReceipt, error) {
	var empty gitpreview.NativeReceipt
	if !validOperation(operation, release.ServiceID) || release.Status != gitpreview.NativeCompleted ||
		release.HeadSHA != operation.HeadSHA || len(release.Conditions) == 0 ||
		!reviewPattern.MatchString(sealedDigestHex(release.ImageDigest)) ||
		ids.Validate(ids.KindDeployment, release.DeploymentID) != nil ||
		ids.Validate(ids.KindRoute, routeID) != nil {
		return empty, ownershipConflict()
	}
	owner, err := ReadOwnership(ctx, service.reader, operation.LifecycleKey, 0)
	if err != nil {
		return empty, err
	}
	route, err := ReadRouteOwnership(ctx, service.reader, operation.LifecycleKey, owner.ReadRevision)
	if err != nil {
		return empty, err
	}
	target, err := service.captureTarget(ctx, operation, release.ServiceID, owner.ReadRevision)
	if err != nil {
		return empty, err
	}
	if route.Revision == 0 || route.Record.RouteID != routeID || !validTarget(target) ||
		!matchesRouteOwner(operation, release.ServiceID, target, route.Record) {
		return empty, ownershipConflict()
	}
	routeReceipt, err := service.routeReceipt(ctx, operation, route)
	if err != nil {
		return empty, err
	}
	if routeReceipt.Status != gitpreview.NativeCompleted {
		return routeReceipt.NativeReceipt, nil
	}
	var previous []keyvalue.Condition
	if owner.Revision != 0 {
		receipt, err := service.publicationReceipt(ctx, operation, release, route.Record, owner)
		if err != nil || receipt.Status != gitpreview.NativeFailed ||
			owner.Record.IdempotencyKey == operation.IdempotencyKey {
			return receipt, err
		}
		// A new head can replace a terminal failed acceptance only after the
		// exact old Task and the current absent hostname pass native review.
		previous = receipt.Conditions
	}
	return service.acceptHostname(
		ctx,
		operation,
		release,
		route.Record,
		target,
		routeReceipt.Conditions,
		owner,
		previous,
	)
}

func (service *Service) acceptHostname(ctx context.Context, operation gitpreview.HeadOperation,
	release gitpreview.ReleaseReceipt, route RouteOwnership, target Target, routeGuards []keyvalue.Condition,
	previousOwner keyvalue.Versioned[Ownership], previous []keyvalue.Condition,
) (gitpreview.NativeReceipt, error) {
	var empty gitpreview.NativeReceipt
	revision := previousOwner.ReadRevision
	state, err := service.edge.ReadAt(ctx, route.HostID, revision)
	if err != nil {
		return empty, err
	}
	observation, err := service.ingress.ReviewPreviewHostname(ctx, publicingress.PreviewHostname{
		HostID: route.HostID, EnvironmentID: route.EnvironmentID, RouteID: route.RouteID,
		ServiceID: route.ServiceID, ReleaseID: release.DeploymentID, Hostname: route.Hostname, TargetPort: route.Port,
	}, revision)
	if err != nil {
		return empty, err
	}
	if state.Active == nil || state.Revision != observation.Revision ||
		!reviewPattern.MatchString(observation.ReviewToken) {
		return empty, ownershipConflict()
	}
	addresses := make([]string, len(observation.Desired.Addresses))
	for index, address := range observation.Desired.Addresses {
		addresses[index] = address.String()
	}
	body := api.PublicIngressApplyRequest{
		ReviewToken: observation.ReviewToken,
		PublicIngressDraft: api.PublicIngressDraft{
			Enabled: observation.Desired.Enabled, Addresses: addresses, RouteIDs: observation.Desired.RouteIDs,
		},
	}
	forward := append(slices.Clone(operation.Conditions), release.Conditions...)
	forward = append(forward, target.Conditions...)
	forward = append(forward, routeGuards...)
	admission := append(slices.Clone(forward), previous...)
	_, applyErr := service.apply(
		ctx,
		route.HostID,
		observation.Revision,
		body,
		operation.IdempotencyKey,
		admission,
		forward,
		func(item storage.Publication) (workqueue.Change, error) {
			record, err := prepareOwnership(operation, release.DeploymentID, route, state, item, observation)
			if err != nil {
				return workqueue.Change{}, err
			}
			change, err := putOwner(OwnershipKey(route.LifecycleKey), ownershipKind, record, previousOwner.Revision)
			if err != nil || previousOwner.Revision == 0 {
				return change, err
			}
			retire, err := workqueue.SupersedePreviewTaskRetention(previousOwner.Record.PublicationTaskID)
			if err != nil {
				keyvalue.ClearMutationValues(change.Mutations)
				return workqueue.Change{}, err
			}
			change.Mutations = append(change.Mutations, retire)
			return change, nil
		},
	)
	owner, err := ReadOwnership(ctx, service.reader, route.LifecycleKey, 0)
	if err != nil {
		return empty, err
	}
	if owner.Revision == previousOwner.Revision {
		if applyErr != nil {
			return empty, applyErr
		}
		return empty, ownershipConflict()
	}
	return service.publicationReceipt(ctx, operation, release, route, owner)
}

func prepareOwnership(operation gitpreview.HeadOperation, releaseID string, route RouteOwnership, state storage.State,
	item storage.Publication, observation publicingress.Preview,
) (Ownership, error) {
	record := Ownership{
		LifecycleKey: route.LifecycleKey, Generation: route.Generation, Hostname: route.Hostname,
		HostID: route.HostID, EnvironmentID: route.EnvironmentID, RouteID: route.RouteID, ServiceID: route.ServiceID,
		ReleaseID: releaseID, HeadSHA: operation.HeadSHA, HeadRevision: operation.HeadRevision,
		ConnectionGeneration: operation.ConnectionGeneration,
		PublicationTaskID:    item.TaskID, IdempotencyKey: operation.IdempotencyKey,
		ReviewedRevision: item.ReviewedRevision, ReviewToken: item.ReviewToken,
		Applied: ingressexecution.Report{Result: ingressexecution.Applied, Receipt: &ingressexecution.Receipt{
			RuntimeID: state.Active.RuntimeID, Revision: item.Revision, Digest: item.Digest,
		}},
	}
	if item.PrivateEdge != nil {
		private, err := item.PrivateEdge.Manifest.Observation()
		if err != nil {
			return Ownership{}, err
		}
		record.Applied.PrivateEdge = &private
	}
	if !validOwnership(record) || state.LastIssued+1 != item.Revision ||
		item.ReviewedRevision != observation.Revision || item.ReviewToken != observation.ReviewToken ||
		!slices.Equal(item.Desired.RouteIDs, observation.Desired.RouteIDs) ||
		!slices.Equal(item.Desired.Addresses, observation.Desired.Addresses) {
		return Ownership{}, ownershipConflict()
	}
	return record, nil
}

func (service *Service) publicationReceipt(ctx context.Context, operation gitpreview.HeadOperation,
	release gitpreview.ReleaseReceipt, route RouteOwnership, owner keyvalue.Versioned[Ownership],
) (gitpreview.NativeReceipt, error) {
	var empty gitpreview.NativeReceipt
	record := owner.Record
	if record.Generation != operation.Generation || record.Hostname != route.Hostname ||
		record.EnvironmentID != route.EnvironmentID || record.HostID != route.HostID ||
		record.RouteID != route.RouteID || record.ServiceID != route.ServiceID ||
		record.HeadRevision > operation.HeadRevision ||
		record.IdempotencyKey == operation.IdempotencyKey && (record.HeadRevision != operation.HeadRevision ||
			record.HeadSHA != operation.HeadSHA || record.ReleaseID != release.DeploymentID) {
		return empty, ownershipConflict()
	}
	task, _, err := service.queue.ReadTask(ctx, record.PublicationTaskID, owner.ReadRevision)
	if err != nil {
		return empty, err
	}
	if task.Task.Action != publicingressoperator.TaskAction || task.Task.TargetID != record.HostID ||
		task.Task.Scope != (workexecution.Scope{}) {
		return empty, ownershipConflict()
	}
	receipt := gitpreview.NativeReceipt{Status: taskStatus(task.Task), Conditions: []keyvalue.Condition{
		{Key: OwnershipKey(record.LifecycleKey), ModRevision: owner.Revision},
		{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
	}}
	if receipt.Status != gitpreview.NativeCompleted {
		return receipt, nil
	}
	conditions, err := ReadAppliedReceipt(ctx, service.queue, task, owner)
	if err != nil {
		return empty, err
	}
	state, err := service.edge.ReadAt(ctx, record.HostID, owner.ReadRevision)
	if err != nil {
		return empty, err
	}
	if !MatchesPublishedHostname(state, record, release.DeploymentID) {
		return empty, ownershipConflict()
	}
	receipt.Conditions = append(
		conditions,
		keyvalue.Condition{Key: storage.Key(record.HostID), ModRevision: state.Revision},
	)
	return receipt, nil
}

// ReadAppliedReceipt proves the exact native Apply effect without requiring its
// revision to still be the latest unrelated Host publication.
func ReadAppliedReceipt(ctx context.Context, queue *workqueue.Repository, task workqueue.TaskSnapshot,
	owner keyvalue.Versioned[Ownership],
) ([]keyvalue.Condition, error) {
	record := owner.Record
	if !validOwnership(record) || task.Task.ID != record.PublicationTaskID ||
		task.Task.Action != publicingressoperator.TaskAction || task.Task.TargetID != record.HostID ||
		task.Task.Scope != (workexecution.Scope{}) || task.Task.FinishedAt == nil ||
		task.Task.Outcome != workexecution.Succeeded || !task.Task.PublicationComplete ||
		task.Task.ExpectedItems != 1 {
		return nil, ownershipConflict()
	}
	workID := ids.DeriveAt(ids.KindWorkItem, task.Task.CreatedAt, task.Task.ID, publicingressoperator.ApplyKind)
	view, err := queue.ReadWork(ctx, task.Task.ID, workID, owner.ReadRevision)
	if err != nil {
		return nil, err
	}
	item := view.Item.Item
	if view.Task.Revision != task.Revision || item.Operation != workexecution.PublicIngress ||
		item.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: record.HostID}) ||
		item.TargetID != record.HostID || item.Phase != workexecution.Settled || item.Outcome != workexecution.Succeeded ||
		item.ActiveAttemptID != "" || item.AttemptNumber == 0 || item.Result == nil ||
		item.Input == nil || *item.Input != task.Task.Intent {
		return nil, ownershipConflict()
	}
	_, terminal, err := queue.ReadAttempt(ctx, task.Task.ID, workID, item.AttemptNumber, owner.ReadRevision)
	if err != nil {
		return nil, err
	}
	attempt := terminal.Attempt
	if terminal.Revision != view.Item.Revision || attempt.Outcome != workexecution.Succeeded ||
		attempt.Direction != workexecution.Forward || attempt.Input != *item.Input ||
		attempt.StartedAt == nil || attempt.FinishedAt == nil || !attempt.FinishedAt.Equal(item.UpdatedAt) ||
		attempt.Executor.HostID != record.HostID || attempt.Result == nil {
		return nil, ownershipConflict()
	}
	expected, err := ingressexecution.ResultReference(attempt, record.Applied)
	if err != nil || *attempt.Result != expected || *item.Result != expected {
		return nil, ownershipConflict()
	}
	return []keyvalue.Condition{
		{Key: OwnershipKey(record.LifecycleKey), ModRevision: owner.Revision},
		{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
		{Key: workqueue.ItemKey(workID), ModRevision: view.Item.Revision},
		{Key: workqueue.AttemptKey(attempt.ID), ModRevision: terminal.Revision},
	}, nil
}

func sealedDigestHex(digest string) string {
	if len(digest) != len("sha256:")+64 || digest[:len("sha256:")] != "sha256:" {
		return ""
	}
	return digest[len("sha256:"):]
}

// MatchesPublishedHostname checks that the current native edge still carries the owned endpoint.
func MatchesPublishedHostname(state storage.State, record Ownership, releaseID string) bool {
	if state.Pending != nil || state.Applied == nil || state.Active == nil || !state.Applied.Matches(*state.Active) ||
		!state.Applied.Desired.Enabled || !slices.Contains(state.Applied.Desired.RouteIDs, record.RouteID) ||
		!slices.Contains(
			state.Applied.Claims,
			storage.Claim{Hostname: record.Hostname, EnvironmentID: record.EnvironmentID},
		) ||
		!edge.HasExactPreviewHostname(state.Applied.Configuration, record.Hostname) ||
		state.Active.RuntimeID != record.Applied.Receipt.RuntimeID ||
		state.Active.Revision < record.Applied.Receipt.Revision {
		return false
	}
	if state.Active.Revision == record.Applied.Receipt.Revision &&
		state.Active.Digest != record.Applied.Receipt.Digest {
		return false
	}
	if record.Applied.PrivateEdge == nil {
		return true
	}
	bindings := state.Applied.PrivateEdge
	return bindings != nil &&
		slices.ContainsFunc(bindings.Manifest.Publications, func(binding ingressexecution.PrivateEdgePublication) bool {
			return binding.Capture == ingressexecution.Receipt(*state.Active) &&
				binding.Origin.Host == record.Hostname && binding.Origin.Path == "/*" &&
				binding.Origin.ReleaseID == releaseID && binding.Origin.Serving
		})
}
