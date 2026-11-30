package publicingressauthority

import (
	"context"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

// CaptureMoveEdge takes a fixed-revision view of the reserved ingress, the
// successful destination runtime and the destination's acknowledged origin.
// The edge Agent still challenges the replacement before it admits traffic.
func (source *OriginAuthority) CaptureMoveEdge(
	ctx context.Context,
	state storage.State,
	candidate ingressexecution.Receipt,
) (*ingressexecution.PrivateEdgeUpdate, []keyvalue.Condition, error) {
	if state.Move == nil || !state.Move.MatchesSource(state) {
		return nil, nil, conflict("Move edge capture requires its reserved incumbent")
	}
	key := storage.Key(state.HostID)
	current, err := source.authority.store.Get(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	if current == nil || current.Entry == nil {
		return nil, nil, conflict("Move edge state is unavailable")
	}
	defer clear(current.Entry.Value)
	revision := current.ReadRevision
	if current.Entry.Key != key || current.Entry.ModRevision != state.Revision || revision < state.Revision {
		return nil, nil, conflict("Move edge state changed before capture")
	}
	local, err := hostbindings.ReadLocalIdentity(ctx, source.authority.store, revision)
	if err != nil {
		return nil, nil, err
	}
	if local.Revision <= 0 || local.Record != state.HostID {
		return nil, nil, conflict("Move requires the local ingress Host")
	}
	move := *state.Move
	destination, err := source.destinations.LoadMoveDestination(ctx, move, revision)
	if err != nil {
		return nil, nil, err
	}
	serving, err := source.authority.acknowledgedProxyRuntime(ctx, move.EnvironmentID, move.ServiceID, revision)
	if err != nil {
		return nil, nil, err
	}
	if destination.Revision <= 0 || destination.ReadRevision != revision || destination.Record.Reservation != move ||
		serving.Revision != destination.Record.SourceRuntimeRevision || serving.Record.Runtime.ReleaseID != move.SourceReleaseID ||
		serving.Record.Source.Executor.HostID != move.SourceHostID {
		return nil, nil, conflict("Move proof no longer matches the serving source and recorded destination")
	}
	origin, guards, err := source.authority.captureAcknowledgedOrigin(ctx, move.DestinationHostID, revision)
	if err != nil {
		return nil, nil, err
	}
	dest := destination.Record.Runtime
	if origin.Executor.HostID != move.DestinationHostID || origin.Executor.AgentID != dest.Source.Executor.AgentID ||
		origin.Executor.Generation < dest.Source.Executor.Generation {
		return nil, nil, conflict("Move origin was not acknowledged by the destination Agent")
	}
	update, err := buildMoveEdge(
		state,
		candidate,
		origin,
		dest.Runtime.ReleaseID,
		hex.EncodeToString(dest.Runtime.ProxyConfigSHA256),
	)
	if err != nil {
		return nil, nil, err
	}
	for _, binding := range update.Manifest.Publications {
		if binding.Capture != candidate || binding.Origin.ReleaseID != dest.Runtime.ReleaseID {
			continue
		}
		proxy, err := moveOriginProxy(dest.Source.Executor,
			core.Route{TargetServiceID: move.ServiceID, TargetPort: binding.Origin.Workload.Port()}, dest)
		if err != nil || !hasReservedProxyAddress(proxy, binding.Origin.Workload) {
			return nil, nil, conflict("Move origin does not use the verified destination proxy address")
		}
	}
	return update, append(guards,
		keyvalue.Condition{Key: hostbindings.LocalIdentityKey(), ModRevision: local.Revision},
		keyvalue.Condition{Key: key, ModRevision: state.Revision},
		keyvalue.Condition{Key: etcd.MoveDestinationKey(move.TaskID), ModRevision: destination.Revision},
		keyvalue.Condition{Key: serviceruntimerecord.Key(move.ServiceID), ModRevision: serving.Revision},
	), nil
}

func buildMoveEdge(state storage.State, candidate ingressexecution.Receipt, destination privateorigin.Publication,
	releaseID, digest string,
) (*ingressexecution.PrivateEdgeUpdate, error) {
	serving := state.ServingPrivateEdge()
	if serving == nil {
		return nil, conflict("Move requires the current private-edge manifest")
	}
	move := *state.Move
	update := &ingressexecution.PrivateEdgeUpdate{
		PreviousGeneration: move.Manifest.Generation,
		PreviousDigest:     move.Manifest.Digest,
		Manifest:           ingressexecution.PrivateEdgeManifest{Generation: move.Manifest.Generation + 1},
	}
	moved := false
	for _, binding := range serving.Manifest.Publications {
		if binding.Capture != move.Source {
			continue
		}
		update.Manifest.Publications = append(update.Manifest.Publications, binding)
		next := binding
		next.Capture = candidate
		if binding.Origin.ReleaseID == move.SourceReleaseID {
			if !slices.Contains(state.Applied.Claims, storage.Claim{
				Hostname: binding.Origin.Host, EnvironmentID: move.EnvironmentID,
			}) {
				return nil, conflict("Move source Route belongs to another Environment")
			}
			var err error
			next.Origin, err = moveReplacement(binding.Origin, destination.Manifest, releaseID, digest)
			if err != nil {
				return nil, err
			}
			next.Endpoint, next.OriginName, next.OriginSPKI = destination.OriginAddress, destination.OriginName, destination.OriginSPKI
			moved = true
		}
		update.Manifest.Publications = append(update.Manifest.Publications, next)
	}
	if !moved || candidate.Digest != move.Source.Digest || update.ValidateFor(candidate, move.Source) != nil {
		return nil, conflict("Move cutover must preserve the incumbent ingress and replace its exact private routes")
	}
	return update, nil
}

func moveReplacement(incumbent ingressexecution.PrivateOriginRoute, destination ingressexecution.PrivateOriginManifest,
	releaseID, digest string,
) (ingressexecution.PrivateOriginRoute, error) {
	var selected ingressexecution.PrivateOriginRoute
	for _, origin := range destination.Routes {
		if !origin.Serving || origin.ReleaseID != releaseID || origin.ProxyDigest != digest ||
			origin.Host != incumbent.Host || origin.Path != incumbent.Path || origin.Workload.Port() != incumbent.Workload.Port() {
			continue
		}
		if selected.Revision != 0 {
			return ingressexecution.PrivateOriginRoute{}, conflict("Move destination has ambiguous acknowledged routes")
		}
		selected = origin
	}
	if selected.Revision == 0 {
		return ingressexecution.PrivateOriginRoute{}, conflict(
			"Move destination does not acknowledge every incumbent route",
		)
	}
	return selected, nil
}
