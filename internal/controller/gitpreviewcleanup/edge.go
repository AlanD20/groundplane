// Package gitpreviewcleanup adapts native Host ingress and hierarchy removal to
// the preview lifecycle's exact generation and immutable acceptance receipts.
package gitpreviewcleanup

import (
	"context"
	"slices"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentqueries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Endpoint is selected by the generation-owned publication receipt. Never
// construct it from mutable labels, the current policy, or hostname lookup.
type Endpoint struct {
	HostID        string
	EnvironmentID string
	RouteID       string
	Hostname      string
}

func (endpoint Endpoint) valid() bool {
	return ids.Validate(ids.KindHost, endpoint.HostID) == nil &&
		ids.Validate(ids.KindEnvironment, endpoint.EnvironmentID) == nil &&
		ids.Validate(ids.KindRoute, endpoint.RouteID) == nil && dnsname.Valid(endpoint.Hostname)
}

type EffectStatus uint8

const (
	EffectPending EffectStatus = iota + 1
	EffectCompleted
	EffectFailed
)

type Evidence struct {
	TaskID     string
	Status     EffectStatus
	Conditions []keyvalue.Condition
}

type Edge struct {
	store    keyvalue.Store
	ingress  *publicingress.Repository
	operator *publicingressoperator.Operator
	queue    *workqueue.Repository
}

func NewEdge(store keyvalue.Store, ingress *publicingress.Repository, operator *publicingressoperator.Operator,
	queue *workqueue.Repository,
) (*Edge, error) {
	if store == nil || ingress == nil || operator == nil || queue == nil {
		return nil, errs.New(errs.KindInternal, "preview withdrawal requires native ingress and Task authority")
	}
	return &Edge{store: store, ingress: ingress, operator: operator, queue: queue}, nil
}

type edgeState struct {
	revision int64
	host     publicingress.State
	claim    publicingress.HostnameClaim
}

func (edge *Edge) read(ctx context.Context, endpoint Endpoint) (edgeState, error) {
	if !endpoint.valid() {
		return edgeState{}, conflict("preview withdrawal has no exact owned endpoint")
	}
	anchor, err := edge.store.Get(ctx, publicingress.Key(endpoint.HostID))
	if err != nil {
		return edgeState{}, err
	}
	if anchor == nil || anchor.ReadRevision <= 0 {
		return edgeState{}, conflict("preview edge snapshot is incomplete")
	}
	if anchor.Entry != nil {
		clear(anchor.Entry.Value)
	}
	host, err := edge.ingress.ReadAt(ctx, endpoint.HostID, anchor.ReadRevision)
	if err != nil {
		return edgeState{}, err
	}
	claim, err := publicingress.ReadHostnameClaim(ctx, edge.store, endpoint.Hostname, anchor.ReadRevision)
	if err != nil {
		return edgeState{}, err
	}
	if claim.HostID != "" && (claim.HostID != endpoint.HostID || claim.EnvironmentID != endpoint.EnvironmentID) {
		return edgeState{}, conflict("preview hostname now has a different native owner")
	}
	return edgeState{revision: anchor.ReadRevision, host: host, claim: claim}, nil
}

// SubmitWithdrawal subtracts exactly one owned Route from the then-active
// configuration. The caller's journal writer must bind this native acceptance
// to the closed preview generation in the same transaction.
func (edge *Edge) SubmitWithdrawal(ctx context.Context, endpoint Endpoint, key string,
	guards publicingressoperator.GuardedApply,
) (Evidence, idempotency.IdempotencyResponse, error) {
	snapshot, err := edge.read(ctx, endpoint)
	if err != nil {
		return Evidence{}, idempotency.IdempotencyResponse{}, err
	}
	if snapshot.host.Pending != nil || snapshot.host.Move != nil {
		return Evidence{Status: EffectPending}, idempotency.IdempotencyResponse{}, nil
	}
	draft, err := withdrawalDraft(snapshot, endpoint)
	if err != nil {
		return Evidence{}, idempotency.IdempotencyResponse{}, err
	}
	if draft == nil {
		return Evidence{Status: EffectCompleted, Conditions: []keyvalue.Condition{snapshot.claim.Guard}},
			idempotency.IdempotencyResponse{}, nil
	}
	declared, found, err := environmentqueries.ReadDeclaredResources(
		ctx,
		edge.store,
		endpoint.EnvironmentID,
		snapshot.revision,
	)
	if err != nil {
		return Evidence{}, idempotency.IdempotencyResponse{}, err
	}
	if !found {
		return Evidence{}, idempotency.IdempotencyResponse{}, conflict(
			"published preview has no owned Route declaration",
		)
	}
	owned := false
	for _, route := range declared.Record.DesiredRoutes {
		if route.Desired.ID == endpoint.RouteID && route.Desired.Host == endpoint.Hostname &&
			route.EnvironmentID == endpoint.EnvironmentID {
			owned = true
		}
		if route.Desired.ID != endpoint.RouteID && route.Desired.Host == endpoint.Hostname &&
			slices.Contains(snapshot.host.Applied.Desired.RouteIDs, route.Desired.ID) {
			return Evidence{}, idempotency.IdempotencyResponse{}, conflict(
				"preview hostname also has a different published Route",
			)
		}
	}
	if !owned {
		return Evidence{}, idempotency.IdempotencyResponse{}, conflict(
			"preview Route no longer matches its immutable identity",
		)
	}
	review, err := edge.operator.PreflightPublicIngress(ctx, endpoint.HostID, snapshot.host.Revision, *draft)
	if err != nil {
		return Evidence{}, idempotency.IdempotencyResponse{}, err
	}
	if !review.CanApply || review.Revision != strconv.FormatInt(snapshot.host.Revision, 10) {
		return Evidence{}, idempotency.IdempotencyResponse{}, conflict(
			"preview withdrawal review no longer matches the Host",
		)
	}
	// Claim revision and immutable Route declaration must remain exact until
	// native Start. The claim stays reserved by Applied while Pending omits it.
	guards.Forward = slices.Concat(guards.Forward, []keyvalue.Condition{
		snapshot.claim.Guard,
		{Key: blueprints.EnvironmentBlueprintHeadKey(endpoint.EnvironmentID), ModRevision: declared.Revision},
	})
	response, err := edge.operator.ApplyPublicIngressGuarded(ctx, endpoint.HostID, snapshot.host.Revision,
		api.PublicIngressApplyRequest{PublicIngressDraft: *draft, ReviewToken: review.ReviewToken}, key, guards)
	if err != nil {
		return Evidence{}, idempotency.IdempotencyResponse{}, err
	}
	return Evidence{Status: EffectPending}, response, nil
}

func withdrawalDraft(snapshot edgeState, endpoint Endpoint) (*api.PublicIngressDraft, error) {
	applied := snapshot.host.Applied
	if snapshot.claim.HostID == "" {
		if applied != nil && slices.Contains(applied.Desired.RouteIDs, endpoint.RouteID) {
			return nil, conflict("preview Route still appears in active ingress without its hostname claim")
		}
		return nil, nil
	}
	if applied == nil || snapshot.host.Active == nil || !applied.Matches(*snapshot.host.Active) ||
		!slices.Contains(
			applied.Claims,
			publicingress.Claim{Hostname: endpoint.Hostname, EnvironmentID: endpoint.EnvironmentID},
		) ||
		!slices.Contains(applied.Desired.RouteIDs, endpoint.RouteID) {
		return nil, conflict("preview hostname claim does not match the exact applied Route")
	}
	draft := &api.PublicIngressDraft{
		Enabled:   applied.Desired.Enabled,
		Addresses: make([]string, 0, len(applied.Desired.Addresses)),
		RouteIDs:  make([]string, 0, len(applied.Desired.RouteIDs)-1),
	}
	for _, address := range applied.Desired.Addresses {
		draft.Addresses = append(draft.Addresses, address.String())
	}
	for _, routeID := range applied.Desired.RouteIDs {
		if routeID != endpoint.RouteID {
			draft.RouteIDs = append(draft.RouteIDs, routeID)
		}
	}
	return draft, nil
}

// ObserveWithdrawal reads the accepted Task and active hostname state at the
// same revision. Its receipt uses point absence, so subsequent updates to
// unrelated hostnames do not hold the preview quota.
func (edge *Edge) ObserveWithdrawal(
	ctx context.Context,
	endpoint Endpoint,
	accepted publicingressoperator.AcceptedApply,
	taskID string,
) (Evidence, error) {
	if accepted.HostID != endpoint.HostID || accepted.PublicationRevision <= 0 || accepted.Digest == "" {
		return Evidence{}, conflict("preview withdrawal has no captured native acceptance")
	}
	snapshot, err := edge.read(ctx, endpoint)
	if err != nil {
		return Evidence{}, err
	}
	task, _, err := edge.queue.ReadTask(ctx, taskID, snapshot.revision)
	if err != nil {
		return Evidence{}, err
	}
	if task.Task.Action != publicingressoperator.TaskAction || task.Task.TargetID != endpoint.HostID ||
		task.Task.Scope != (workexecution.Scope{}) {
		return Evidence{}, conflict("preview withdrawal Task has a different native owner")
	}
	if pending := snapshot.host.Pending; pending != nil && pending.TaskID == taskID &&
		(pending.Revision != accepted.PublicationRevision || pending.Digest != accepted.Digest) {
		return Evidence{}, conflict("pending preview withdrawal differs from its native acceptance")
	}
	if task.Task.FinishedAt == nil || snapshot.host.Pending != nil && snapshot.host.Pending.TaskID == taskID {
		return Evidence{Status: EffectPending}, nil
	}
	taskGuard := keyvalue.Condition{Key: workqueue.TaskKey(taskID), ModRevision: task.Revision}
	if task.Task.Outcome != workexecution.Succeeded {
		return Evidence{Status: EffectFailed, TaskID: task.Task.ID, Conditions: []keyvalue.Condition{taskGuard}}, nil
	}
	if snapshot.host.Pending != nil || snapshot.host.Move != nil {
		return Evidence{Status: EffectPending}, nil
	}
	if applied := snapshot.host.Applied; applied != nil && applied.TaskID == taskID &&
		(applied.Revision != accepted.PublicationRevision || applied.Digest != accepted.Digest) {
		return Evidence{}, conflict("active preview withdrawal differs from its native acceptance")
	}
	if task.Task.ExpectedItems != 1 ||
		task.Task.Intent.ID != ids.DeriveAt(
			ids.KindPlan,
			task.Task.CreatedAt,
			taskID,
			publicingressoperator.ApplyKind,
		) {
		return Evidence{}, conflict("successful withdrawal does not identify native ingress work")
	}
	workID := ids.DeriveAt(ids.KindWorkItem, task.Task.CreatedAt, taskID, publicingressoperator.ApplyKind)
	work, err := edge.queue.ReadWork(ctx, taskID, workID, snapshot.revision)
	if err != nil {
		return Evidence{}, err
	}
	item := work.Item.Item
	if item.Operation != workexecution.PublicIngress || item.TargetID != endpoint.HostID ||
		item.Phase != workexecution.Settled || item.Outcome != workexecution.Succeeded || item.Result == nil || item.ActiveAttemptID != "" {
		return Evidence{}, conflict("preview withdrawal native Work is not settled")
	}
	if draft, err := withdrawalDraft(snapshot, endpoint); err != nil || draft != nil {
		if err != nil {
			return Evidence{}, err
		}
		return Evidence{}, conflict("successful withdrawal does not have an absent preview hostname")
	}
	return Evidence{Status: EffectCompleted, Conditions: []keyvalue.Condition{
		taskGuard, snapshot.claim.Guard, {Key: workqueue.ItemKey(item.ID), ModRevision: work.Item.Revision},
	}}, nil
}

func conflict(message string) error { return errs.New(errs.KindStateConflict, message) }
