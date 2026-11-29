package etcd

import (
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

func TestMoveFinishRequiresExactPromotionAndRetiredSource(t *testing.T) {
	store := &releaseRenderInputTestStore{newMemoryTaskStore()}
	ledger := &ReleaseLedger{store: store}
	ctx := t.Context()
	destination := moveDestinationFixture(t)
	move, runtime := destination.Reservation, destination.Runtime
	releaseID := runtime.Runtime.ReleaseID
	cutover := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}
	readyRevision, err := store.Put(ctx, MoveDestinationKey(move.TaskID), []byte("ready"))
	if err != nil {
		t.Fatal(err)
	}
	ready := keyvalue.Versioned[MoveDestination]{Record: destination, Revision: readyRevision}
	terminal := domain.TerminalSummary{
		ReleaseID: releaseID, FinalServingReleaseID: releaseID, Outcome: domain.StateCompleted,
		AttemptIDs:    []string{runtime.Source.AttemptID},
		EffectDigests: []string{destination.ServingProof.SHA256, cutover.SHA256},
	}
	projection := domain.ServiceProjection{
		EnvironmentID: move.EnvironmentID, ServiceID: move.ServiceID,
		ServingReleaseID: releaseID, CurrentSuccessfulReleaseID: releaseID,
	}
	put := func(key, kind string, record any) keyvalue.Mutation {
		t.Helper()
		value, err := releases.EncodeReleaseRecord(kind, record)
		if err != nil {
			t.Fatal(err)
		}
		return keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value}
	}
	commit := func(conditions []keyvalue.Condition, mutations ...keyvalue.Mutation) keyvalue.TransactionResult {
		t.Helper()
		result, err := store.Transact(ctx, conditions, mutations)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	requireCommit := func(result keyvalue.TransactionResult) int64 {
		t.Helper()
		if !result.Succeeded {
			t.Fatal("fixture write did not commit")
		}
		return result.Revision
	}
	canonical := put(
		serviceruntimerecord.Key(move.ServiceID),
		"service-acknowledged-runtime",
		runtime,
	)
	serving := put(
		releases.ReleaseProjectionKey(move.ServiceID),
		"service-release-projection",
		projection,
	)
	summary := put(releases.ReleaseTerminalKey(releaseID), "release-terminal-summary", terminal)
	sourceKey := MoveSourceRuntimeKey(move.TaskID)
	drainKey := publicingress.MoveDrainKey(move.TaskID)
	at := runtime.Source.AcknowledgedAt
	edgeHost := ids.New(ids.KindHost)
	edge := workexecution.Item{
		ID: ids.New(
			ids.KindWorkItem,
		), TaskID: move.TaskID, TargetID: edgeHost, Operation: workexecution.PublicIngress,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: edgeHost},
		Claims:    []workexecution.Claim{{HostID: edgeHost, ScopeID: edgeHost}},
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Minute), Input: &cutover,
		AttemptNumber: 2, Phase: workexecution.Settled, Outcome: workexecution.Succeeded, Result: &cutover, Cleanup: workexecution.CleanupNone,
		FirstFailure: &cutover, FirstFailureAttempt: 1,
	}
	edgeValue, err := workqueue.EncodeItem(edge)
	if err != nil {
		t.Fatal(err)
	}
	promoted := requireCommit(commit(
		nil,
		canonical,
		serving,
		summary,
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   workqueue.ItemKey(edge.ID),
			Value: edgeValue,
		},
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: sourceKey, Value: []byte("incumbent")},
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: drainKey, Value: []byte("draining")},
	))
	if _, _, err = ledger.moveFinishedRuntime(ctx, move, ready, cutover, promoted); err == nil {
		t.Fatal("completion accepted while the incumbent still needed retirement")
	}
	// A recovered Applied cutover retains its first failed attempt. Requiring
	// the consumed destination key to be absent here would block both Waive and
	// Task finish, which is the only operation entitled to delete it.
	task := workexecution.Task{
		ID: move.TaskID, Action: workexecution.ActionMove, Actor: workexecution.OperatorActor, TargetID: move.ServiceID,
		Scope: workexecution.Scope{
			ProjectID:     ids.New(ids.KindProject),
			EnvironmentID: move.EnvironmentID,
		},
		Intent: cutover, CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Minute),
		PublicationComplete: true, ExpectedItems: 3, Progress: workexecution.Progress{Waiting: 1, Succeeded: 2},
		MoveCutover: &workexecution.MoveCutoverGrant{
			WorkItemID: edge.ID, AttemptID: ids.New(ids.KindAttempt), EdgeHostID: edgeHost, Input: cutover, StartedAt: at,
		},
	}
	discard := workexecution.Item{
		ID: workexecution.MoveDestinationDiscardWorkID(
			task,
		), TaskID: move.TaskID, TargetID: move.ServiceID,
		Operation: workexecution.ServiceLifecycle, Phase: workexecution.Waiting, Cleanup: workexecution.CleanupNone,
		Placement: workexecution.Placement{
			Executor: workexecution.Agent,
			HostID:   move.DestinationHostID,
		},
		Claims:    []workexecution.Claim{{HostID: move.DestinationHostID, ScopeID: move.ServiceID}},
		CreatedAt: at, UpdatedAt: at, Deadline: task.Deadline, Wait: &workexecution.Wait{Reason: workexecution.WaitInput},
	}
	taskBytes, err := workqueue.EncodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	discardBytes, err := workqueue.EncodeItem(discard)
	if err != nil {
		t.Fatal(err)
	}
	waiting := requireCommit(commit(
		nil,
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   workqueue.TaskKey(task.ID),
			Value: taskBytes,
		},
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   workqueue.ItemKey(discard.ID),
			Value: discardBytes,
		},
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   workqueue.QueueKey(discard),
			Value: []byte("waiting"),
		},
	))
	view := workqueue.View{Task: workqueue.TaskSnapshot{Task: task, Revision: waiting},
		Item: workqueue.ItemSnapshot{Item: discard, Revision: waiting}, ReadRevision: waiting}
	bad := edge
	bad.Outcome = workexecution.Failed
	if _, err := ledger.preparePromotedMoveDiscard(ctx, view, workqueue.ItemSnapshot{Item: bad, Revision: promoted},
		ready, keyvalue.Condition{Key: "/test/preparation"}, at.Add(time.Second)); err == nil {
		t.Fatal("failed edge authorized successful destination settlement")
	}
	if _, err := ledger.preparePromotedMoveDiscard(ctx, view, workqueue.ItemSnapshot{Item: edge, Revision: waiting},
		ready, keyvalue.Condition{Key: "/test/preparation"}, at.Add(time.Second)); err == nil {
		t.Fatal("edge result from another revision authorized destination settlement")
	}
	decision, err := ledger.preparePromotedMoveDiscard(
		ctx,
		view,
		workqueue.ItemSnapshot{Item: edge, Revision: promoted},
		ready,
		keyvalue.Condition{Key: "/test/preparation"},
		at.Add(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(decision.Mutations)
	done := requireCommit(commit(decision.Conditions, decision.Mutations...))
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{
		Keys: []string{
			workqueue.ItemKey(discard.ID),
			MoveDestinationKey(task.ID),
			sourceKey,
		}, Revision: done,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearValues(read.Values)
	settled, err := workqueue.DecodeItem(read.Values[0].Value)
	if err != nil || settled.Phase != workexecution.Settled || settled.Outcome != workexecution.Succeeded ||
		settled.Input != nil || settled.AttemptNumber != 0 || read.Values[1] == nil ||
		read.Values[2] == nil {
		t.Fatalf(
			"waiver did not settle without effects while preserving readiness and source: %v",
			err,
		)
	}
	retired := requireCommit(commit(nil,
		keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: sourceKey},
		keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: drainKey},
	))
	foreignCutover := workexecution.Input{SHA256: strings.Repeat("d", 64)}
	if _, _, err = ledger.moveFinishedRuntime(ctx, move, ready, foreignCutover, retired); err == nil {
		t.Fatal("completion accepted a terminal history for a different cutover")
	}
	guards, observed, err := ledger.moveFinishedRuntime(ctx, move, ready, cutover, retired)
	if err != nil || observed != promoted {
		t.Fatalf("exact terminal evidence was rejected: promotion=%d err=%v", observed, err)
	}
	requireCommit(commit(nil, keyvalue.Mutation{
		Type: keyvalue.MutationPut, Key: drainKey, Value: []byte("concurrent drain"),
	}))
	if commit(
		guards,
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   "/test/complete",
			Value: []byte("complete"),
		},
	).Succeeded {
		t.Fatal("completion committed after exact retirement evidence changed")
	}
}

func TestMoveFinishAcceptsLaterEdgeApplyOnlyWhileDestinationServes(t *testing.T) {
	destination := moveDestinationFixture(t)
	move, runtime := destination.Reservation, destination.Runtime
	route := core.Route{
		ID: ids.New(ids.KindRoute), TargetServiceID: move.ServiceID, Host: "app.example.com",
		Path: "/", TargetPort: 8080, Exposure: "public",
	}
	routeIDs := []string{route.ID}
	render := releaserender.ReleaseRenderInput{
		Projection: environmentprojection.EnvironmentComposeProjection{
			DesiredRoutes: []environmentprojection.EnvironmentRouteProjection{{Desired: route}},
		},
	}
	active := move.Source
	active.Revision += 5
	active.Digest = "sha256:" + strings.Repeat("d", 64)
	manifest := ingressexecution.PrivateEdgeManifest{
		Generation: move.Manifest.Generation + 5,
		Publications: []ingressexecution.PrivateEdgePublication{{
			Capture: active, RouteKey: strings.Repeat("e", 64), OriginName: "destination.example.com",
			Endpoint: netip.MustParseAddrPort("10.0.0.2:8443"), OriginSPKI: [32]byte{1},
			Origin: ingressexecution.PrivateOriginRoute{
				Token: [32]byte{1}, Revision: 2, Host: route.Host, Path: "/*",
				ReleaseID: runtime.Runtime.ReleaseID, ProxyDigest: hex.EncodeToString(runtime.Runtime.ProxyConfigSHA256),
				Workload: netip.MustParseAddrPort("10.0.0.3:8080"), Serving: true,
			},
		}},
	}
	observe := func() *ingressexecution.PrivateEdgeObservation {
		t.Helper()
		observation, err := manifest.Observation()
		if err != nil {
			t.Fatal(err)
		}
		return &observation
	}
	receipt := publicingress.Receipt(active)
	state := publicingress.State{
		Active: &receipt, PrivateEdge: observe(),
		Applied: &publicingress.Publication{
			Desired: publicingress.Desired{RouteIDs: routeIDs},
			Claims: []publicingress.Claim{
				{Hostname: route.Host, EnvironmentID: move.EnvironmentID},
			},
			PrivateEdge: &ingressexecution.PrivateEdgeUpdate{Manifest: manifest},
		},
	}
	if !moveFinishedEdge(state, move, render, routeIDs, runtime) {
		t.Fatal("verified destination was rejected after a later edge publication")
	}
	state.PrivateEdge = &ingressexecution.PrivateEdgeObservation{
		Generation: manifest.Generation + 1, Digest: "sha256:" + strings.Repeat("f", 64),
	}
	if !moveFinishedEdge(state, move, render, routeIDs, runtime) {
		t.Fatal("restoration of a later edge publication blocked the still-serving destination")
	}
	state.Move = &move
	if moveFinishedEdge(state, move, render, routeIDs, runtime) {
		t.Fatal("completion accepted its own held edge")
	}
	state.Move = nil
	manifest.Publications[0].Origin.ReleaseID = move.SourceReleaseID
	state.PrivateEdge = observe()
	if moveFinishedEdge(state, move, render, routeIDs, runtime) {
		t.Fatal("completion accepted the incumbent as the active origin")
	}
}
