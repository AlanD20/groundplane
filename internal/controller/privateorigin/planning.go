package privateorigin

import (
	"context"
	"crypto/rand"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// Source supplies the current public trust registration and the exact proved
// Service proxy at one revision. Neither peer nor workload is operator input.
type Source interface {
	CapturePrivateOrigin(context.Context, hostplacement.Snapshot, workexecution.Scope, string) (OriginSource, error)
}

type OriginSource struct {
	EnvironmentID string
	Route         core.Route
	Proxy         ingressexecution.NetworkRoute
	Workload      netip.AddrPort
	OriginAddress netip.AddrPort
	OriginName    string
	OriginSPKI    [32]byte
	Conditions    []keyvalue.Condition
}

func prepareOriginInput(view workqueue.View, selected hostplacement.Snapshot, prior keyvalue.Versioned[storage.State],
	proof OriginSource, at time.Time,
) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	capture, err := capturePlan(task, selected, prior.Record, item.TargetName, proof)
	if err != nil {
		return workqueue.Change{}, err
	}
	capture.WorkItemID = item.ID
	digest, err := capture.Capture.SHA256()
	if err != nil {
		return workqueue.Change{}, err
	}
	reservation, err := storage.PrepareBegin(capture, prior, selected.Conditions)
	if err != nil {
		return workqueue.Change{}, err
	}
	ref := workexecution.Input{ID: privateOriginWorkInputID(task, item.ID), SHA256: digest}
	ready, err := workqueue.PrepareInput(view.Task, view.Item, ref, at)
	if err != nil {
		keyvalue.ClearMutationValues(reservation.Mutations)
		return workqueue.Change{}, err
	}
	change, err := workqueue.JoinChanges(reservation, ready)
	if err != nil {
		keyvalue.ClearMutationValues(reservation.Mutations)
		keyvalue.ClearMutationValues(ready.Mutations)
	}
	return change, err
}

// PreparePublication seals one origin addition. The caller publishes its
// accepted Task and the returned authority in the same transaction.
func (work *Work) PreparePublication(ctx context.Context, task workexecution.Task, routeID string,
	revision int64, source Source, at time.Time,
) (workexecution.Task, workexecution.Item, workqueue.Change, error) {
	if source == nil || task.Action != workexecution.ActionApply || task.Scope.EnvironmentID == "" ||
		ids.Validate(ids.KindRoute, routeID) != nil || ids.Validate(ids.KindTask, task.ID) != nil {
		return workexecution.Task{}, workexecution.Item{}, workqueue.Change{}, conflict(
			"private origin requires an accepted Host Task and Route",
		)
	}
	selected, err := work.placement.ResolveRemote(ctx, task.TargetID, revision, workexecution.PrivateOrigin)
	if err != nil {
		return workexecution.Task{}, workexecution.Item{}, workqueue.Change{}, err
	}
	prior, err := storage.ReadState(ctx, work.reader, task.TargetID, revision)
	if err != nil {
		return workexecution.Task{}, workexecution.Item{}, workqueue.Change{}, err
	}
	proof, err := source.CapturePrivateOrigin(ctx, selected, task.Scope, routeID)
	if err != nil {
		return workexecution.Task{}, workexecution.Item{}, workqueue.Change{}, err
	}
	capture, err := capturePlan(task, selected, prior.Record, routeID, proof)
	if err != nil {
		return workexecution.Task{}, workexecution.Item{}, workqueue.Change{}, err
	}
	digest, err := capture.Capture.SHA256()
	if err != nil {
		return workexecution.Task{}, workexecution.Item{}, workqueue.Change{}, err
	}
	ref := workexecution.Input{
		ID:     ids.DeriveAt(ids.KindPlan, task.CreatedAt, task.ID, string(workexecution.PrivateOrigin)),
		SHA256: digest,
	}
	prepared := workexecution.CloneTask(task)
	prepared.Intent, prepared.ExpectedItems, prepared.UpdatedAt = ref, 1, at
	item := workexecution.Item{
		ID:     ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, string(workexecution.PrivateOrigin)),
		TaskID: task.ID, TargetID: task.TargetID, TargetName: task.TargetName,
		Placement: selected.Placement, Operation: workexecution.PrivateOrigin,
		Claims: []workexecution.Claim{{HostID: task.TargetID, ScopeID: task.TargetID}},
		Input:  &ref, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		CreatedAt: at, UpdatedAt: at, Deadline: acceptedaction.ExecutionDeadline(prepared, at, recoveryTimeout),
	}
	if err := workexecution.ValidateGraph(prepared, []workexecution.Item{item}); err != nil {
		return workexecution.Task{}, workexecution.Item{}, workqueue.Change{}, err
	}
	change, err := storage.PrepareBegin(capture, prior, selected.Conditions)
	if err != nil {
		return workexecution.Task{}, workexecution.Item{}, workqueue.Change{}, err
	}
	return prepared, item, change, nil
}

func capturePlan(task workexecution.Task, selected hostplacement.Snapshot, prior storage.State,
	routeID string, proof OriginSource,
) (storage.Plan, error) {
	route, proxy := proof.Route, proof.Proxy
	addressMatches := false
	for _, address := range proxy.Addresses {
		addressMatches = addressMatches || address == proof.Workload
	}
	if proof.EnvironmentID != task.Scope.EnvironmentID || route.ID != routeID || route.Exposure != "public" ||
		proxy.EnvironmentID != proof.EnvironmentID || proxy.RouteID != route.ID ||
		proxy.ServiceID != route.TargetServiceID || proxy.AgentGeneration != selected.Identity.Generation ||
		proof.Workload.Port() != route.TargetPort || !addressMatches {
		return storage.Plan{}, conflict("private origin evidence differs from the selected Release and Route")
	}
	path := route.Path
	if path == "/" {
		path = "/*"
	}
	plan := ingressexecution.PrivateOriginPlan{
		HostID: selected.Identity.HostID, TaskID: task.ID, EnvironmentID: proof.EnvironmentID,
		ServiceID: proxy.ServiceID, ReleaseID: proxy.ReleaseID, OriginAddress: proof.OriginAddress,
		OriginName: proof.OriginName, OriginSPKI: proof.OriginSPKI,
	}
	if prior.Applied != nil {
		plan.Previous, plan.PreviousRuntimeID = prior.Applied.Observation, prior.Applied.RuntimeID
		plan.Manifest.Routes = slices.Clone(prior.Applied.Manifest.Routes)
	}
	plan.Manifest.Generation = plan.Previous.Generation + 1
	plan.Added = ingressexecution.PrivateOriginRoute{
		Revision: plan.Manifest.Generation, Host: route.Host, Path: path, ReleaseID: proxy.ReleaseID,
		ProxyDigest: proxy.ProxyDigest, Workload: proof.Workload, Serving: true,
	}
	if _, err := rand.Read(plan.Added.Token[:]); err != nil {
		return storage.Plan{}, err
	}
	plan.Manifest.Routes = append(plan.Manifest.Routes, plan.Added)
	guards := slices.Clone(proof.Conditions)
	slices.SortFunc(guards, func(a, b keyvalue.Condition) int { return strings.Compare(a.Key, b.Key) })
	guards = slices.Compact(guards)
	return storage.Plan{
		Capture:           plan,
		Executor:          selected.Identity,
		ProcessGeneration: selected.ProcessGeneration,
		Guards:            guards,
	}, nil
}
