package gitreleasebridge

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func TestGitRefreshSuccessRequiresExactAppliedResultAndRelease(t *testing.T) {
	now := time.Now().UTC()
	task := workexecution.Task{ID: ids.New(ids.KindTask), CreatedAt: now}
	host := ids.New(ids.KindHost)
	configuration := []byte("same Caddy configuration")
	source := ingressexecution.Receipt{
		RuntimeID: strings.Repeat("a", 64), Revision: 2, Digest: storage.Digest(configuration),
	}
	candidate := source
	candidate.Revision++
	before := ingressexecution.PrivateEdgePublication{
		Capture: source, RouteKey: strings.Repeat("b", 64), OriginName: "origin.example.test",
		Endpoint: netip.MustParseAddrPort("10.41.0.2:29081"), OriginSPKI: [32]byte{1},
		Origin: ingressexecution.PrivateOriginRoute{
			Host: "app.example.test", Path: "/*", Workload: netip.MustParseAddrPort("10.42.0.3:8080"),
			ReleaseID: ids.New(
				ids.KindDeployment,
			), ProxyDigest: strings.Repeat("c", 64), Serving: true,
			Token: [32]byte{1}, Revision: 1,
		},
	}
	after := before
	after.Capture = candidate
	after.Origin.ReleaseID = ids.New(ids.KindDeployment)
	after.Origin.ProxyDigest = strings.Repeat("d", 64)
	after.Origin.Token, after.Origin.Revision = [32]byte{2}, 2
	old, err := (ingressexecution.PrivateEdgeManifest{
		Generation: 1, Publications: []ingressexecution.PrivateEdgePublication{before},
	}).Observation()
	if err != nil {
		t.Fatal(err)
	}
	hold := storage.GitRefreshReservation{
		TaskID: task.ID, EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
		SourceHostID: ids.New(
			ids.KindHost,
		), SourceReleaseID: before.Origin.ReleaseID, Source: source,
		Manifest: old, Process: [16]byte{1}, Routes: []storage.GitRefreshRoute{
			{RouteID: ids.New(ids.KindRoute), Binding: before},
		},
	}
	update := &ingressexecution.PrivateEdgeUpdate{
		PreviousGeneration: old.Generation, PreviousDigest: old.Digest,
		Manifest: ingressexecution.PrivateEdgeManifest{
			Generation: 2, Publications: []ingressexecution.PrivateEdgePublication{before, after},
		},
	}
	observed, err := update.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	addresses := []netip.Addr{netip.MustParseAddr("10.40.0.2")}
	plan := ingressexecution.Plan{
		HostID: host, TaskID: task.ID, Revision: candidate.Revision, Digest: candidate.Digest,
		Addresses: addresses, Configuration: configuration, Predecessor: &source, PrivateEdge: update,
	}
	digest, err := plan.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	active := storage.Receipt(candidate)
	state := storage.State{
		HostID: host, Revision: 8, LastIssued: active.Revision, Active: &active, PrivateEdge: &observed,
		GitRefresh: &hold, Applied: &storage.Publication{
			TaskID: task.ID, Revision: active.Revision, Digest: active.Digest, Authorized: true,
			ReviewToken: digest, Configuration: configuration, PrivateEdge: update,
			Desired: storage.Desired{
				Enabled:   true,
				RouteIDs:  []string{hold.Routes[0].RouteID},
				Addresses: addresses,
			},
			Claims: []storage.Claim{
				{Hostname: before.Origin.Host, EnvironmentID: hold.EnvironmentID},
			},
		},
	}
	preparation := etcd.DirectReleasePreparation{
		GitRefresh: &etcd.DirectReleaseGitRefresh{EdgeHostID: host, Reservation: hold},
		Intent:     release.Intent{ID: after.Origin.ReleaseID},
	}
	input := workexecution.Input{
		ID: ids.DeriveAt(
			ids.KindPlan,
			now,
			task.ID,
			publicingressoperator.ApplyKind,
		), SHA256: digest,
	}
	item := workexecution.Item{
		ID:            workexecution.GitRefreshEdgeWorkID(task),
		Input:         &input,
		AttemptNumber: 1,
	}
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: task.ID, WorkItemID: item.ID, Number: 1,
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, HostID: host, AgentID: ids.New(ids.KindAgent), Generation: 1,
		},
		Direction: workexecution.Recovery, Input: input, AssignedAt: now, Deadline: now.Add(time.Minute),
		StartedAt: &now,
	}
	report := ingressexecution.Report{
		Result:      ingressexecution.Applied,
		Receipt:     &candidate,
		PrivateEdge: &observed,
	}
	result, err := ingressexecution.ResultReference(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	attempt.FinishedAt, attempt.Result, attempt.Outcome, item.Result = &now, &result, workexecution.Succeeded, &result
	if !matchesAppliedGitRefresh(task, item, attempt, preparation, state) {
		t.Fatal("exact recovered Applied evidence did not prove Git refresh")
	}
	other := preparation
	other.Intent.ID = ids.New(ids.KindDeployment)
	if matchesAppliedGitRefresh(task, item, attempt, other, state) {
		t.Fatal("applied edge proof was accepted for an unrelated Release")
	}
	report = ingressexecution.Report{
		Result:      ingressexecution.Restored,
		Receipt:     &source,
		PrivateEdge: &old,
	}
	restored, err := ingressexecution.ResultReference(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	item.Result, attempt.Result = &restored, &restored
	if matchesAppliedGitRefresh(task, item, attempt, preparation, state) {
		t.Fatal("settled restoration was accepted as an applied edge refresh")
	}
}
