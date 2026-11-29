package etcd

import (
	"bytes"
	"context"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareMoveFinish binds terminal success to source retirement, current
// acknowledged ingress, and the promoted destination. It removes only the
// consumed Move readiness record. The caller joins Task and reservation finish.
func (ledger *ReleaseLedger) PrepareMoveFinish(
	ctx context.Context,
	view workqueue.View,
	request DirectReleasePreparation,
	render releaserender.ReleaseRenderInput,
	edge, cleanup workexecution.Item,
) (workqueue.Change, error) {
	var empty workqueue.Change
	task, release := view.Task.Task, view.Item.Item
	if request.Move == nil || task.Stop != nil || task.MoveCutover == nil ||
		task.Progress.Succeeded != task.ExpectedItems || !task.PublicationComplete || task.FinishedAt != nil ||
		task.CollectionStartedAt != nil || view.Task.Revision <= 0 || view.ReadRevision < view.Task.Revision {
		return empty, moveFinishConflict(
			"Move must prove successful cutover and source retirement, or prove destination discard",
		)
	}
	move := request.Move.Reservation
	grant := task.MoveCutover
	if edge.Operation != workexecution.PublicIngress || cleanup.Operation != workexecution.ServiceLifecycle ||
		request.MatchMoveWork(task, edge) != nil || request.MatchMoveWork(task, cleanup) != nil ||
		grant.EdgeHostID != request.Move.EdgeHostID || grant.WorkItemID != edge.ID ||
		edge.Input == nil || *edge.Input != grant.Input || !settledMoveSuccess(edge) || !settledMoveSuccess(cleanup) ||
		release.Operation != workexecution.Release ||
		release.ID != request.Configuration.WorkItemID ||
		release.TaskID != task.ID ||
		release.TargetID != move.ServiceID ||
		release.Placement != request.Configuration.Placement ||
		!settledMoveSuccess(release) {
		return empty, moveFinishConflict(
			"Move reports do not settle the captured runtime, edge and cleanup Work",
		)
	}
	if err := request.ValidatePrivateOriginRoutes(render); err != nil {
		return empty, err
	}
	destination, err := ledger.LoadMoveDestination(ctx, move, view.ReadRevision)
	if err != nil {
		return empty, err
	}
	runtime := destination.Record.Runtime
	if runtime.Runtime.ReleaseID != request.Intent.ID || runtime.Source.WorkItemID != release.ID ||
		runtime.Source.Input != *release.Input || runtime.Source.Checkpoint.Evidence != *release.Result ||
		destination.Record.OperationID != request.Intent.OperationID ||
		destination.Record.PublicationID != request.Manifest.Record.PublicationID {
		return empty, moveFinishConflict(
			"Move destination readiness differs from its completed Release",
		)
	}
	guards, promotionRevision, err := ledger.moveFinishedRuntime(
		ctx,
		move,
		destination,
		*edge.Result,
		view.ReadRevision,
	)
	if err != nil {
		return empty, err
	}
	state, err := publicingress.NewRepository(ledger.store).
		ReadAt(ctx, request.Move.EdgeHostID, view.ReadRevision)
	if err != nil {
		return empty, err
	}
	if state.Revision <= promotionRevision ||
		!moveFinishedEdge(state, move, render, request.PrivateOriginRouteIDs, runtime) {
		return empty, moveFinishConflict(
			"Move edge has not released its hold while serving the captured destination Routes",
		)
	}
	destinationKey := MoveDestinationKey(task.ID)
	return workqueue.Change{
		Conditions: append(guards,
			keyvalue.Condition{Key: publicingress.Key(state.HostID), ModRevision: state.Revision},
			keyvalue.Condition{Key: destinationKey, ModRevision: destination.Revision},
		),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: destinationKey}},
	}, nil
}

func settledMoveSuccess(item workexecution.Item) bool {
	return item.Validate() == nil && item.Phase == workexecution.Settled &&
		item.Outcome == workexecution.Succeeded &&
		item.AttemptNumber > 0 &&
		item.Input != nil &&
		item.Result != nil
}

func (ledger *ReleaseLedger) moveFinishedRuntime(
	ctx context.Context,
	move publicingress.MoveReservation,
	destination keyvalue.Versioned[MoveDestination],
	cutover workexecution.Input,
	revision int64,
) ([]keyvalue.Condition, int64, error) {
	return ledger.movePromotionConditions(ctx, move, destination, cutover, revision, true)
}

// movePromotionConditions proves the immutable promotion before or after
// source retirement. The aggregate finish additionally requires retirement.
func (ledger *ReleaseLedger) movePromotionConditions(
	ctx context.Context,
	move publicingress.MoveReservation,
	destination keyvalue.Versioned[MoveDestination],
	cutover workexecution.Input,
	revision int64,
	retired bool,
) ([]keyvalue.Condition, int64, error) {
	runtime := destination.Record.Runtime
	releaseID := runtime.Runtime.ReleaseID
	keys := []string{
		serviceruntimerecord.Key(move.ServiceID),
		releases.ReleaseProjectionKey(move.ServiceID),
		releases.ReleaseTerminalKey(releaseID),
	}
	if retired {
		keys = append(
			keys,
			MoveSourceRuntimeKey(move.TaskID),
			publicingress.MoveDrainKey(move.TaskID),
		)
	}
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, 0, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(keys) {
		return nil, 0, releases.CorruptReleaseRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	canonical, projectionValue, terminalValue := read.Values[0], read.Values[1], read.Values[2]
	promoted := keyvalue.RevisionOf(canonical)
	if promoted <= destination.Revision || promoted > revision ||
		keyvalue.RevisionOf(projectionValue) != promoted ||
		keyvalue.RevisionOf(terminalValue) != promoted ||
		retired && (read.Values[3] != nil || read.Values[4] != nil) {
		return nil, 0, moveFinishConflict(
			"Move requires an atomically promoted destination and any required source retirement",
		)
	}
	for index, value := range read.Values[:3] {
		if value.Key != keys[index] {
			return nil, 0, releases.CorruptReleaseRecord()
		}
	}
	expected, err := releases.EncodeReleaseRecord("service-acknowledged-runtime", runtime)
	if err != nil {
		return nil, 0, err
	}
	defer clear(expected)
	projection, err := decodeReleaseProjection(projectionValue, move.EnvironmentID, move.ServiceID)
	if err != nil {
		return nil, 0, err
	}
	terminal, err := releases.DecodeReleaseRecord[domain.TerminalSummary](
		terminalValue.Value,
		"release-terminal-summary",
	)
	if err != nil || !bytes.Equal(canonical.Value, expected) || projection.ServingReleaseID != releaseID ||
		projection.CurrentSuccessfulReleaseID != releaseID ||
		projection.ActiveOperationID != "" ||
		terminal.ReleaseID != releaseID ||
		terminal.FinalServingReleaseID != releaseID ||
		terminal.Outcome != domain.StateCompleted ||
		!slices.Equal(terminal.AttemptIDs, []string{runtime.Source.AttemptID}) ||
		!slices.Equal(terminal.EffectDigests, []string{destination.Record.ServingProof.SHA256, cutover.SHA256}) {
		return nil, 0, moveFinishConflict(
			"Move serving projection does not acknowledge the exact Release and cutover",
		)
	}
	guards := make([]keyvalue.Condition, 0, len(keys))
	for index, key := range keys {
		guards = append(
			guards,
			keyvalue.Condition{Key: key, ModRevision: keyvalue.RevisionOf(read.Values[index])},
		)
	}
	return guards, promoted, nil
}

func moveFinishedEdge(
	state publicingress.State,
	move publicingress.MoveReservation,
	render releaserender.ReleaseRenderInput,
	routeIDs []string,
	runtime serviceruntimerecord.Record,
) bool {
	if state.Active == nil || state.Applied == nil || state.Applied.PrivateEdge == nil || state.PrivateEdge == nil ||
		state.Move != nil &&
			state.Move.TaskID == move.TaskID ||
		state.Pending != nil && state.Pending.TaskID == move.TaskID ||
		state.Active.RuntimeID != move.Source.RuntimeID ||
		state.Active.Revision <= move.Source.Revision ||
		state.PrivateEdge.Generation <= move.Manifest.Generation ||
		len(routeIDs) == 0 {
		return false
	}
	active := ingressexecution.Receipt(*state.Active)
	manifest := state.Applied.PrivateEdge.Manifest
	applied, err := manifest.Observation()
	// A later failed edge Apply can retain its staged manifest after restoring
	// the active receipt. Its validated publication preserves every predecessor
	// binding, so the active publication still supplies the serving Routes.
	if err != nil || state.PrivateEdge.Generation < applied.Generation ||
		state.PrivateEdge.Generation == applied.Generation && *state.PrivateEdge != applied ||
		slices.ContainsFunc(manifest.Publications,
			func(binding ingressexecution.PrivateEdgePublication) bool {
				return binding.Capture == active && binding.Origin.ReleaseID == move.SourceReleaseID
			}) {
		return false
	}
	matched := 0
	digest := hex.EncodeToString(runtime.Runtime.ProxyConfigSHA256)
	for _, projection := range render.Projection.DesiredRoutes {
		route := projection.Desired
		if _, selected := slices.BinarySearch(routeIDs, route.ID); !selected {
			continue
		}
		if !slices.Contains(state.Applied.Desired.RouteIDs, route.ID) ||
			!slices.Contains(state.Applied.Claims,
				publicingress.Claim{Hostname: route.Host, EnvironmentID: move.EnvironmentID}) ||
			!activeMoveRouteMatches(manifest, active, route, runtime.Runtime.ReleaseID, digest) {
			return false
		}
		matched++
	}
	return matched == len(routeIDs)
}

func activeMoveRouteMatches(
	manifest ingressexecution.PrivateEdgeManifest,
	active ingressexecution.Receipt,
	route core.Route,
	releaseID, digest string,
) bool {
	path := route.Path
	if path == "/" {
		path = "/*"
	}
	matches := 0
	for _, binding := range manifest.Publications {
		origin := binding.Origin
		if binding.Capture != active || origin.Host != route.Host || origin.Path != path {
			continue
		}
		if !origin.Serving || origin.ReleaseID != releaseID || origin.ProxyDigest != digest ||
			origin.Workload.Port() != route.TargetPort {
			return false
		}
		matches++
	}
	return matches == 1
}

func moveFinishConflict(message string) error {
	return errs.New(errs.KindStateConflict, message)
}
