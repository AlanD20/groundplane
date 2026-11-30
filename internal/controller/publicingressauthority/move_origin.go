package publicingressauthority

import (
	"context"
	"encoding/hex"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/privateorigin"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

type MoveDestinations interface {
	LoadMoveDestination(
		context.Context,
		publicingress.MoveReservation,
		int64,
	) (keyvalue.Versioned[etcd.MoveDestination], error)
}

// CaptureMoveDestinationOrigin selects the proven destination before the
// ingress switches. A captured origin still needs a prepared edge challenge
// before it can receive traffic.
func (source *OriginAuthority) CaptureMoveDestinationOrigin(ctx context.Context, edgeHostID, taskID string,
	selected hostplacement.Snapshot, scope workexecution.Scope, routeID string,
) (privateorigin.MoveOriginSource, error) {
	var proof privateorigin.MoveOriginSource
	origin, err := source.capturePrivateOrigin(
		ctx,
		selected,
		scope,
		routeID,
		func(route core.Route) (NetworkRoute, []keyvalue.Condition, error) {
			revision := selected.ReadRevision
			state, err := publicingress.NewRepository(source.authority.store).ReadAt(ctx, edgeHostID, revision)
			if err != nil {
				return NetworkRoute{}, nil, err
			}
			move := state.Move
			if move == nil || move.TaskID != taskID || move.EnvironmentID != scope.EnvironmentID ||
				move.DestinationHostID != selected.Identity.HostID || move.ServiceID != route.TargetServiceID ||
				state.Pending != nil || !move.MatchesSource(state) || !slices.Contains(state.Applied.Desired.RouteIDs, route.ID) {
				return NetworkRoute{}, nil, conflict("Move origin requires its reserved source and applied Route")
			}
			destination, err := source.destinations.LoadMoveDestination(ctx, *move, revision)
			if err != nil {
				return NetworkRoute{}, nil, err
			}
			if destination.Revision <= 0 || destination.Revision > revision || destination.ReadRevision != revision ||
				destination.Record.Reservation != *move {
				return NetworkRoute{}, nil, conflict("Move origin has no exact destination readiness")
			}
			// Source acknowledgement remains authoritative up to the exact cutover.
			serving, err := source.authority.acknowledgedProxyRuntime(
				ctx,
				scope.EnvironmentID,
				move.ServiceID,
				revision,
			)
			if err != nil {
				return NetworkRoute{}, nil, err
			}
			if serving.Revision != destination.Record.SourceRuntimeRevision ||
				serving.Record.Runtime.ReleaseID != move.SourceReleaseID ||
				serving.Record.Source.Executor.HostID != move.SourceHostID ||
				!moveSourceRoute(state, route, hex.EncodeToString(serving.Record.Runtime.ProxyConfigSHA256)) {
				return NetworkRoute{}, nil, conflict("Move source changed after its destination was staged")
			}
			proxy, err := moveOriginProxy(selected.Identity, route, destination.Record.Runtime)
			if err != nil {
				return NetworkRoute{}, nil, err
			}
			proof.DestinationWorkID = destination.Record.Runtime.Source.WorkItemID
			proof.DestinationResult = destination.Record.Runtime.Source.Checkpoint.Evidence
			return proxy, append(slices.Clone(selected.Conditions),
				keyvalue.Condition{Key: publicingress.Key(edgeHostID), ModRevision: state.Revision},
				keyvalue.Condition{Key: etcd.MoveDestinationKey(taskID), ModRevision: destination.Revision},
				keyvalue.Condition{Key: serviceruntimerecord.Key(move.ServiceID), ModRevision: serving.Revision},
				keyvalue.Condition{Key: deletions.TombstoneKey("service", move.ServiceID)},
			), nil
		},
	)
	if err != nil {
		return privateorigin.MoveOriginSource{}, err
	}
	proof.OriginSource = origin
	return proof, nil
}

var _ privateorigin.MoveSource = (*OriginAuthority)(nil)

func moveSourceRoute(state publicingress.State, route core.Route, digest string) bool {
	path := route.Path
	if path == "/" {
		path = "/*"
	}
	serving := state.ServingPrivateEdge()
	if serving == nil {
		return false
	}
	matches := 0
	for _, binding := range serving.Manifest.Publications {
		origin := binding.Origin
		if binding.Capture == state.Move.Source && origin.Serving && origin.ReleaseID == state.Move.SourceReleaseID &&
			origin.ProxyDigest == digest && origin.Host == route.Host && origin.Path == path &&
			origin.Workload.Port() == route.TargetPort {
			matches++
		}
	}
	return matches == 1
}

func moveOriginProxy(
	agent workexecution.Identity,
	route core.Route,
	runtime serviceruntimerecord.Record,
) (NetworkRoute, error) {
	owner := runtime.Source.Executor
	if owner.HostID != agent.HostID || owner.AgentID != agent.AgentID || owner.Generation > agent.Generation ||
		runtime.Runtime.ServiceID != route.TargetServiceID || runtime.Runtime.ProxyGeneration == 0 {
		return NetworkRoute{}, conflict("Move destination proxy belongs to another Host or Release")
	}
	native, err := executionplan.OpenNativeServingRuntime(runtime.EnvironmentID, runtime.Runtime.ServiceID,
		runtime.Runtime.CurrentArtifact, nil)
	if err != nil {
		return NetworkRoute{}, err
	}
	configuration, err := executionplan.OpenProxyConfiguration(native.Proxy)
	if err != nil || configuration.ReleaseID != runtime.Runtime.ReleaseID ||
		configuration.Generation != runtime.Runtime.ProxyGeneration ||
		!slices.ContainsFunc(configuration.Ports, func(port serviceproxy.Port) bool {
			return port.Number == route.TargetPort && port.Protocol == serviceproxy.TCP
		}) {
		return NetworkRoute{}, conflict("Move destination proxy does not serve the captured TCP port")
	}
	zones := make([]string, 0, len(native.Artifact.GetNetworks()))
	for _, network := range native.Artifact.GetNetworks() {
		zones = append(zones, network.GetNetworkId())
	}
	address, zone, observation, count, err := serviceruntimerecord.TunnelOrigin(runtime, route.TargetPort, zones)
	if err != nil {
		return NetworkRoute{}, conflict("Move destination lacks a captured private proxy address for the Route")
	}
	private, err := netip.ParseAddrPort(address)
	if err != nil {
		return NetworkRoute{}, conflict("Move destination proxy address is invalid")
	}
	return NetworkRoute{RouteID: route.ID, EnvironmentID: runtime.EnvironmentID, ServiceID: runtime.Runtime.ServiceID,
		ReleaseID: runtime.Runtime.ReleaseID, ProxyComposeName: observation.GetProxyComposeName(),
		ProxyDigest: hex.EncodeToString(runtime.Runtime.ProxyConfigSHA256), AgentGeneration: agent.Generation,
		ExpectedReplicas: count, Addresses: map[string]netip.AddrPort{zone: private}, Target: observation}, nil
}
