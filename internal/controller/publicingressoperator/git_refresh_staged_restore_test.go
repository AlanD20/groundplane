package publicingressoperator

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func TestGitStagedRestorationRequiresExactLiveHeldRoute(t *testing.T) {
	state, report, nextRelease := gitStagedRestorationFixture(t)
	plan := state.PendingPlan()
	targets, err := gitRefreshStagedRestoreTargets(state, plan, report, nextRelease)
	if err != nil || len(targets) != 1 {
		t.Fatalf("staged restoration did not capture its active Route: %v", err)
	}
	target := targets[0]
	if target.Source != state.GitRefresh.Source || target.Process != state.GitRefresh.Process ||
		target.Manifest != *report.PrivateEdge || target.CandidateReleaseID != nextRelease ||
		target.RouteKey != state.GitRefresh.Routes[0].Binding.RouteKey {
		t.Fatal("runtime proof omitted original held authority")
	}
	var observed atomic.Int64
	observer := gitRestorationObserverFunc(
		func(_ context.Context, proof ingressexecution.RestoredCandidateDrain) (uint64, error) {
			observed.Add(1)
			if proof != target {
				return 0, conflict("unexpected Route witness")
			}
			return 0, nil
		},
	)
	if err := observeGitRefreshStagedRestoration(t.Context(), observer, targets); err != nil || observed.Load() != 1 {
		t.Fatalf("exact live predecessor proof failed: %v", err)
	}
	busy := gitRestorationObserverFunc(func(context.Context, ingressexecution.RestoredCandidateDrain) (uint64, error) {
		return 1, nil
	})
	if err := observeGitRefreshStagedRestoration(t.Context(), busy, targets); err == nil {
		t.Fatal("runtime accepted live candidate traffic")
	}
	notStaged := report
	notStaged.PrivateEdge = &state.GitRefresh.Manifest
	if _, err := gitRefreshStagedRestoreTargets(state, plan, notStaged, nextRelease); err == nil {
		t.Fatal("old manifest was substituted for a staged observation")
	}
	if _, err := gitRefreshStagedRestoreTargets(state, plan, report, ids.New(ids.KindDeployment)); err == nil {
		t.Fatal("another Release was substituted for the sealed candidate")
	}
}

func gitStagedRestorationFixture(t *testing.T) (storage.State, ingressexecution.Report, string) {
	t.Helper()
	configuration := []byte(`{"apps":{}}`)
	source := ingressexecution.Receipt{
		RuntimeID: strings.Repeat("a", 64), Revision: 2, Digest: fmt.Sprintf("sha256:%x", sha256.Sum256(configuration)),
	}
	candidate := source
	candidate.Revision++
	routeID, oldRelease, nextRelease := ids.New(ids.KindRoute), ids.New(ids.KindDeployment), ids.New(ids.KindDeployment)
	environmentID, taskID := ids.New(ids.KindEnvironment), ids.New(ids.KindTask)
	old := ingressexecution.PrivateEdgePublication{
		Capture: source, RouteKey: strings.Repeat("b", 64), Endpoint: netip.MustParseAddrPort("10.20.0.2:29081"),
		OriginName: "origin.example.com", OriginSPKI: [32]byte{3},
		Origin: ingressexecution.PrivateOriginRoute{
			Token: [32]byte{1}, Revision: 2, Host: "app.example.com", Path: "/*", ReleaseID: oldRelease,
			ProxyDigest: strings.Repeat("c", 64), Workload: netip.MustParseAddrPort("10.20.0.4:8080"), Serving: true,
		},
	}
	oldManifest := ingressexecution.PrivateEdgeManifest{
		Generation:   2,
		Publications: []ingressexecution.PrivateEdgePublication{old},
	}
	oldObserved, err := oldManifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	next := old
	next.Capture, next.Origin.ReleaseID = candidate, nextRelease
	next.Origin.Token[0], next.Origin.Revision = 2, 3
	newManifest := ingressexecution.PrivateEdgeManifest{
		Generation:   3,
		Publications: []ingressexecution.PrivateEdgePublication{old, next},
	}
	staged, err := newManifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	applied := &storage.Publication{
		TaskID: ids.New(ids.KindTask), Revision: source.Revision, Digest: source.Digest, Configuration: configuration,
		Desired: storage.Desired{
			Enabled:   true,
			RouteIDs:  []string{routeID},
			Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.1")},
		},
		Claims:      []storage.Claim{{Hostname: old.Origin.Host, EnvironmentID: environmentID}},
		PrivateEdge: &ingressexecution.PrivateEdgeUpdate{Manifest: oldManifest},
	}
	pending := applied.Clone()
	pending.TaskID, pending.Revision, pending.Authorized = taskID, candidate.Revision, true
	pending.PrivateEdge = &ingressexecution.PrivateEdgeUpdate{
		PreviousGeneration: oldObserved.Generation, PreviousDigest: oldObserved.Digest, Manifest: newManifest,
	}
	active := storage.Receipt(source)
	state := storage.State{
		HostID: ids.New(ids.KindHost), Active: &active, Applied: applied, Pending: pending, PrivateEdge: &oldObserved,
		GitRefresh: &storage.GitRefreshReservation{
			TaskID: taskID, EnvironmentID: environmentID, ServiceID: ids.New(ids.KindService),
			SourceHostID: ids.New(ids.KindHost), SourceReleaseID: oldRelease, Source: source, Manifest: oldObserved,
			Process: [16]byte{1}, Routes: []storage.GitRefreshRoute{{RouteID: routeID, Binding: old}},
		},
	}
	return state, ingressexecution.Report{
		Result:      ingressexecution.Restored,
		Receipt:     &source,
		PrivateEdge: &staged,
	}, nextRelease
}

type gitRestorationObserverFunc func(context.Context, ingressexecution.RestoredCandidateDrain) (uint64, error)

func (fn gitRestorationObserverFunc) ObserveRestoredCandidateDrain(
	ctx context.Context,
	proof ingressexecution.RestoredCandidateDrain,
) (uint64, error) {
	return fn(ctx, proof)
}
