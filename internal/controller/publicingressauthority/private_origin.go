package publicingressauthority

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/privateorigin"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentqueries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type OriginProxyObserver interface {
	ObserveServicesForProcess(context.Context, string, uint64, [16]byte, []*agentpb.ServiceObservationTarget) (
		*agentpb.ServiceObservationResult, error,
	)
}

type OriginAuthority struct {
	authority    *Authority
	observer     OriginProxyObserver
	destinations MoveDestinations
}

var _ privateorigin.Source = (*OriginAuthority)(nil)

func NewOriginAuthority(
	store keyvalue.Store,
	releases interface {
		Releases
		MoveDestinations
	},
	observer OriginProxyObserver,
) (*OriginAuthority, error) {
	if store == nil || releases == nil || observer == nil {
		return nil, errs.New(
			errs.KindValidationFailed,
			"private origin requires serving Release, Host and live proxy authority",
		)
	}
	return &OriginAuthority{authority: New(store, releases, nil), observer: observer, destinations: releases}, nil
}

// CapturePrivateOrigin prepares a destination. The edge must subsequently
// challenge its mTLS relay before routing traffic to this publication.
func (source *OriginAuthority) CapturePrivateOrigin(ctx context.Context, selected hostplacement.Snapshot,
	scope workexecution.Scope, routeID string,
) (privateorigin.OriginSource, error) {
	return source.capturePrivateOrigin(
		ctx,
		selected,
		scope,
		routeID,
		func(route core.Route) (NetworkRoute, []keyvalue.Condition, error) {
			_, proxy, fences, err := source.authority.proxy(ctx, selected.Identity, scope.EnvironmentID,
				route.TargetServiceID, route.ID, route.TargetPort, selected.ReadRevision)
			return proxy, fences, err
		},
	)
}

func (source *OriginAuthority) capturePrivateOrigin(ctx context.Context, selected hostplacement.Snapshot,
	scope workexecution.Scope, routeID string, resolve func(core.Route) (NetworkRoute, []keyvalue.Condition, error),
) (privateorigin.OriginSource, error) {
	var empty privateorigin.OriginSource
	environmentID := scope.EnvironmentID
	identity, revision := selected.Identity, selected.ReadRevision
	if identity.Validate() != nil || identity.Executor != workexecution.Agent ||
		selected.ProcessGeneration == [16]byte{} ||
		revision <= 0 ||
		selected.Placement.HostID != identity.HostID ||
		selected.Placement.Executor != workexecution.Agent ||
		ids.Validate(ids.KindEnvironment, environmentID) != nil ||
		ids.Validate(ids.KindRoute, routeID) != nil {
		return empty, conflict("private origin requires exact Route and destination Agent authority")
	}
	scopeGuards, err := source.scopeConditions(ctx, scope, revision)
	if err != nil {
		return empty, err
	}
	peer, guards, err := storage.ReadPeer(ctx, source.authority.store, identity.HostID, revision)
	if err != nil {
		return empty, err
	}
	if peer.Revision <= 0 || peer.ReadRevision != revision || peer.Record.Enrollment.HostID != identity.HostID ||
		peer.Record.Enrollment.AgentID != identity.AgentID {
		return empty, conflict("private origin peer belongs to a different Host enrollment")
	}
	route, head, err := source.route(ctx, environmentID, routeID, revision)
	if err != nil {
		return empty, err
	}
	proxy, fences, err := resolve(route)
	if err != nil {
		return empty, err
	}
	workload := originProxyAddress(proxy, route.TargetPort)
	if err := source.observe(ctx, selected, proxy, workload); err != nil {
		return empty, err
	}
	guards = append(guards, fences...)
	guards = append(guards, scopeGuards...)
	guards = append(
		guards,
		keyvalue.Condition{Key: blueprints.EnvironmentBlueprintHeadKey(environmentID), ModRevision: head},
		keyvalue.Condition{Key: deletions.TombstoneKey("environment", environmentID)},
	)
	return privateorigin.OriginSource{
		EnvironmentID: environmentID, Route: route, Proxy: proxy, Workload: workload, Conditions: guards,
		OriginAddress: peer.Record.Address, OriginName: peer.Record.DNSName, OriginSPKI: peer.Record.SPKI,
	}, nil
}

func (source *OriginAuthority) scopeConditions(ctx context.Context, scope workexecution.Scope,
	revision int64,
) ([]keyvalue.Condition, error) {
	if scope.Validate() != nil || scope.TenantID == "" || scope.ProjectID == "" || scope.EnvironmentID == "" {
		return nil, conflict("private origin requires an exact tenant Environment scope")
	}
	keys := []string{hierarchy.EnvironmentKey(scope.EnvironmentID), hierarchy.ProjectKey(scope.ProjectID)}
	read, err := source.authority.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, incomplete("private origin Environment ownership is unavailable")
	}
	defer keyvalue.ClearValues(read.Values)
	if read.ReadRevision != revision || len(read.Values) != len(keys) {
		return nil, incomplete("private origin Environment ownership snapshot is incomplete")
	}
	guards := make([]keyvalue.Condition, 0, len(keys))
	for index, value := range read.Values {
		if value == nil || value.Key != keys[index] || value.ModRevision <= 0 || value.ModRevision > revision {
			return nil, conflict("private origin Environment ownership changed")
		}
		guards = append(guards, keyvalue.Condition{Key: value.Key, ModRevision: value.ModRevision})
	}
	environment, environmentErr := hierarchy.DecodeEnvironment(read.Values[0].Value)
	project, projectErr := hierarchy.DecodeProject(read.Values[1].Value)
	if environmentErr != nil || projectErr != nil || environment.ID != scope.EnvironmentID ||
		environment.ProjectID != scope.ProjectID || environment.DeletionTaskID != "" ||
		project.ID != scope.ProjectID || project.TenantID != scope.TenantID || project.Kind != hierarchy.ProjectKindTenant ||
		project.DeletionTaskID != "" {
		return nil, conflict("private origin Environment belongs to another scope or is being removed")
	}
	return guards, nil
}

func (source *OriginAuthority) route(
	ctx context.Context,
	environmentID, routeID string,
	revision int64,
) (core.Route, int64, error) {
	declared, found, err := environmentqueries.ReadDeclaredResources(
		ctx,
		source.authority.store,
		environmentID,
		revision,
	)
	if err != nil {
		return core.Route{}, 0, err
	}
	if !found || declared.ReadRevision != revision || declared.Revision <= 0 {
		return core.Route{}, 0, conflict("private origin Route has no current Environment declaration")
	}
	for _, route := range declared.Record.DesiredRoutes {
		if route.EnvironmentID == environmentID && route.Desired.ID == routeID && route.Desired.Exposure == "public" &&
			route.Desired.Host != "" && route.Desired.TargetPort != 0 {
			return route.Desired, declared.Revision, nil
		}
	}
	return core.Route{}, 0, conflict("private origin requires a public Route in the selected Environment")
}

func originProxyAddress(proxy ingressexecution.NetworkRoute, port uint16) netip.AddrPort {
	var selected netip.AddrPort
	for _, address := range proxy.Addresses {
		if address.Addr().Is4() && address.Addr().IsPrivate() && address.Port() == port &&
			(!selected.IsValid() || address.Compare(selected) < 0) {
			selected = address
		}
	}
	return selected
}

func (source *OriginAuthority) observe(ctx context.Context, selected hostplacement.Snapshot,
	proxy ingressexecution.NetworkRoute, workload netip.AddrPort,
) error {
	if proxy.Target == nil || proxy.ExpectedReplicas == 0 || !workload.IsValid() {
		return conflict("private origin has no acknowledged workload proxy address")
	}
	target := proto.CloneOf(proxy.Target)
	target.ProxyAddress = workload.Addr().String()
	targets := []*agentpb.ServiceObservationTarget{target}
	result, err := source.observer.ObserveServicesForProcess(ctx, selected.Identity.AgentID,
		selected.Identity.Generation, selected.ProcessGeneration, targets)
	if err != nil {
		return err
	}
	request := &agentpb.ObserveServices{RequestId: result.GetRequestId(), Targets: targets}
	if err := serviceobservation.ValidateResult(request, result); err != nil {
		return err
	}
	row := result.Observations[0]
	state := serviceobservation.SummarizeProxy(row.GetReplicas(), proxy.ExpectedReplicas, row.GetProxyState())
	if state != serviceobservation.Healthy && state != serviceobservation.Running {
		return conflict("destination Agent did not observe the exact proxy address, configuration and ready Release")
	}
	return nil
}
