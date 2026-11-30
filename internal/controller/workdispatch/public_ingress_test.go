package workdispatch

import (
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPublicIngressDispatchUsesExactTypedGitPruneAssignment(t *testing.T) {
	host := ids.New(ids.KindHost)
	ctx := t.Context()
	now := time.Now().UTC()
	task := workexecution.Task{
		ID:       ids.New(ids.KindTask),
		Action:   workexecution.ActionDeploy,
		TargetID: ids.New(ids.KindService),
		Scope: workexecution.Scope{
			TenantID: ids.New(ids.KindTenant), EnvironmentID: ids.New(ids.KindEnvironment),
		},
		CreatedAt:      now,
		AcceptedIntent: &workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		After:          []string{ids.New(ids.KindTask)},
	}
	item := workexecution.Item{
		ID:        workexecution.GitRefreshPruneWorkID(task),
		TaskID:    task.ID,
		TargetID:  host,
		Operation: workexecution.PublicIngress,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host},
		CreatedAt: now,
		Claims:    []workexecution.Claim{{HostID: host, ScopeID: host}},
	}
	plan := ingressexecution.RestoredPrivateEdgePrunePlan{
		HostID:  host,
		TaskID:  task.ID,
		Capture: dispatchPruneCapture(t),
	}
	digest, err := plan.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), WorkItemID: item.ID, TaskID: task.ID,
		Number: 1, Direction: workexecution.Forward, AssignedAt: now, Deadline: now.Add(time.Minute),
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, HostID: host, AgentID: ids.New(ids.KindAgent), Generation: 1,
		},
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest},
	}
	payload, err := ingressexecution.EncodeRestoredPrivateEdgePruneAssignment(attempt, plan)
	if err != nil {
		t.Fatal(err)
	}
	view := workqueue.ResumeView{
		Work:    workqueue.View{Task: workqueue.TaskSnapshot{Task: task}, Item: workqueue.ItemSnapshot{Item: item}},
		Attempt: workqueue.AttemptSnapshot{Attempt: attempt},
	}
	delivery := &AgentDeliveries{publicIngress: dispatchIngressOwner{assignment: payload}}
	message, err := delivery.message(ctx, view)
	if err != nil || !proto.Equal(message.GetPublicIngressAssignment(), payload) {
		t.Fatalf("dispatch refused exact typed Git prune: %v", err)
	}
	foreign := view
	foreign.Attempt.Attempt.ID = ids.New(ids.KindAttempt)
	if _, err := delivery.message(ctx, foreign); err == nil {
		t.Fatal("dispatch accepted evidence for another native attempt")
	}
	ordinary := view
	ordinary.Work.Task.Task.Action = workexecution.ActionApply
	if _, err := delivery.message(ctx, ordinary); err == nil {
		t.Fatal("ordinary ingress Work accepted a typed Git prune assignment")
	}
}

type dispatchIngressOwner struct {
	assignment *agentpb.PublicIngressAssignment
}

func (owner dispatchIngressOwner) LoadWorkAssignment(
	context.Context,
	workqueue.ResumeView,
) (*agentpb.PublicIngressAssignment, error) {
	return owner.assignment, nil
}

func (dispatchIngressOwner) ReconcileInterrupted(
	context.Context,
	workqueue.ResumeView,
	agentregistration.WorkAuthorization,
) error {
	return nil
}

func dispatchPruneCapture(t *testing.T) ingressexecution.RestoredPrivateEdgePrune {
	t.Helper()
	source := ingressexecution.PrivateEdgePublication{
		Capture: ingressexecution.Receipt{
			RuntimeID: strings.Repeat("a", 64),
			Revision:  8,
			Digest:    "sha256:" + strings.Repeat("b", 64),
		},
		RouteKey: strings.Repeat("c", 64),
		Endpoint: netip.MustParseAddrPort(
			"10.40.0.5:29081",
		),
		OriginName: "origin.example.test",
		OriginSPKI: [32]byte{1},
		Origin: ingressexecution.PrivateOriginRoute{
			Token: [32]byte{
				2,
			},
			Revision:    7,
			Host:        "app.example.test",
			Path:        "/*",
			ReleaseID:   ids.New(ids.KindDeployment),
			ProxyDigest: strings.Repeat("d", 64),
			Workload:    netip.MustParseAddrPort("10.50.0.5:80"),
			Serving:     true,
		},
	}
	candidate := source
	candidate.Capture.Revision++
	candidate.Origin.ReleaseID = ids.New(ids.KindDeployment)
	candidate.Origin.Token[0]++
	candidate.Origin.Workload = netip.MustParseAddrPort("10.50.0.6:80")
	original := ingressexecution.PrivateEdgeManifest{
		Generation:   3,
		Publications: []ingressexecution.PrivateEdgePublication{source},
	}
	previous, err := original.Observation()
	if err != nil {
		t.Fatal(err)
	}
	staged := ingressexecution.PrivateEdgeManifest{
		Generation: 4, Publications: []ingressexecution.PrivateEdgePublication{source, candidate},
	}
	observed, err := staged.Observation()
	if err != nil {
		t.Fatal(err)
	}
	proof := ingressexecution.RestoredCandidateDrain{
		Source: source.Capture, Candidate: candidate.Capture, SourceReleaseID: source.Origin.ReleaseID,
		CandidateReleaseID: candidate.Origin.ReleaseID, RouteKey: source.RouteKey,
		Host: source.Origin.Host, Path: source.Origin.Path, Process: [16]byte{5}, Manifest: observed,
	}
	return ingressexecution.RestoredPrivateEdgePrune{
		Source:    proof.Source,
		Candidate: proof.Candidate,
		Original:  original,
		Staged: ingressexecution.PrivateEdgeUpdate{
			PreviousGeneration: previous.Generation,
			PreviousDigest:     previous.Digest,
			Manifest:           staged,
		},
		Observed:           observed,
		Selected:           []ingressexecution.PrivateEdgePublication{source},
		SourceReleaseID:    proof.SourceReleaseID,
		CandidateReleaseID: proof.CandidateReleaseID,
		Process:            proof.Process,
		Drain:              []ingressexecution.RestoredCandidateDrainEvidence{{Witness: proof}},
	}
}
