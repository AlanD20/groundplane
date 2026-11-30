package ingressruntime

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// SVC-15. Unknown prune execution must only inspect, and lost acknowledgement
// must resend the exact saved result without any host call.
func TestRestoredPruneRequiresStartAndReplaysWithoutHostEffects(t *testing.T) {
	plan, attempt, expected := pruneRuntimeFixture(t)
	path := filepath.Join(t.TempDir(), "native")
	journal, err := agentworkjournal.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := journal.Close(); err != nil {
			t.Error(err)
		}
	})
	host := &pruneTestHost{next: expected}
	executor, err := NewExecutor(journal, host)
	if err != nil {
		t.Fatal(err)
	}
	exchange := &pruneTestExchange{journal: journal, rejectStart: true}
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), attempt, plan, exchange); err == nil ||
		host.writes != 0 {
		t.Fatalf("denied Start reached the prune effect: %v", err)
	}
	exchange.rejectStart, exchange.loseResponse = false, true
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), attempt, plan, exchange); !errors.Is(
		err,
		errPruneResponseLost,
	) ||
		host.writes != 1 {
		t.Fatalf("fresh prune did not save its exact result before transport loss: %v", err)
	}
	first := proto.CloneOf(exchange.report)
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = agentworkjournal.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	executor, err = NewExecutor(journal, host)
	if err != nil {
		t.Fatal(err)
	}
	exchange.journal, exchange.reconcile, exchange.loseResponse = journal, true, false
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), attempt, plan, exchange); err != nil ||
		host.writes != 1 || host.observations != 0 || !proto.Equal(exchange.report, first) {
		t.Fatalf("outbox replay repeated host work or changed evidence: %v", err)
	}
	// A different native attempt can have crashed before saving its report.
	// Reconciliation of that attempt may only inspect its expected next manifest.
	attempt.ID, attempt.WorkItemID = ids.New(ids.KindAttempt), ids.New(ids.KindWorkItem)
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), attempt, plan, exchange); err != nil ||
		host.writes != 1 || host.observations != 1 || host.ordinary != 0 {
		t.Fatalf("reconciled prune used another host effect: %v", err)
	}
}

// SVC-15. A fresh Recovery Start is still observation-only. It can settle
// only when the exact sealed plan's pruned manifest is already observable.
func TestRestoredPruneFreshRecoveryOnlyObserves(t *testing.T) {
	plan, attempt, expected := pruneRuntimeFixture(t)
	attempt.ID, attempt.Number, attempt.Direction = ids.New(ids.KindAttempt), 2, workexecution.Recovery
	assignment, err := ingressexecution.EncodeRestoredPrivateEdgePruneAssignment(attempt, plan)
	if err != nil {
		t.Fatal(err)
	}
	decoded, capture, err := ingressexecution.DecodeRestoredPrivateEdgePruneAssignment(assignment, attempt.Executor)
	if err != nil || !workexecution.SameAssignment(decoded, attempt) {
		t.Fatalf("typed assignment lost its exact Recovery binding: %v", err)
	}
	journal, err := agentworkjournal.Open(filepath.Join(t.TempDir(), "native"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := journal.Close(); err != nil {
			t.Error(err)
		}
	})
	host := &pruneTestHost{next: expected}
	executor, err := NewExecutor(journal, host)
	if err != nil {
		t.Fatal(err)
	}
	exchange := &pruneTestExchange{journal: journal}
	wrong := decoded
	wrong.Input.SHA256 = strings.Repeat("0", 64)
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), wrong, capture, exchange); err == nil ||
		exchange.attempt.ID != "" {
		t.Fatalf("incorrect seal reached Recovery Start: %v", err)
	}
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), decoded, capture, exchange); err != nil {
		t.Fatal(err)
	}
	_, report, err := ingressexecution.DecodeReport(exchange.report, attempt.Executor)
	if err != nil || report.Result != ingressexecution.RestoredPrivateEdgePruned ||
		report.ValidateForRestoredPrivateEdgePrune(
			plan,
		) != nil || host.writes != 0 || host.ordinary != 0 || host.observations != 1 {
		t.Fatalf("fresh Recovery did not settle solely from exact observation: %v", err)
	}
}

// SVC-15. A staged observation alone grants no mutation. A later fresh Start
// can complete the exact prune using that terminal witness, while reconnect
// and a substituted witness may never enter the write path.
func TestRestoredPruneCompletionRequiresFreshStartAndExactWitness(t *testing.T) {
	plan, attempt, expected := pruneRuntimeFixture(t)
	journal, err := agentworkjournal.Open(filepath.Join(t.TempDir(), "native"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := journal.Close(); err != nil {
			t.Error(err)
		}
	})
	host := &pruneTestHost{next: expected, inspectStaged: true}
	executor, err := NewExecutor(journal, host)
	if err != nil {
		t.Fatal(err)
	}
	exchange := &pruneTestExchange{journal: journal, reconcile: true}
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), attempt, plan, exchange); err != nil {
		t.Fatal(err)
	}
	_, original, err := ingressexecution.DecodeReport(exchange.report, attempt.Executor)
	if err != nil || original.Result != ingressexecution.Uncertain || host.writes != 0 || host.observations != 1 {
		t.Fatalf("reconciled original Start bypassed the independent staged Recovery: %v", err)
	}
	attempt.ID, attempt.Number, attempt.Direction = ids.New(ids.KindAttempt), 2, workexecution.Recovery
	attempt.AssignedAt = exchange.terminal.FinishedAt.Add(time.Second)
	exchange.reconcile = false
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), attempt, plan, exchange); err != nil {
		t.Fatal(err)
	}
	_, observed, err := ingressexecution.DecodeReport(exchange.report, attempt.Executor)
	if err != nil || observed.Result != ingressexecution.RestoredPrivateEdgeStaged ||
		observed.ValidateForRestoredPrivateEdgePrune(plan) != nil || host.writes != 0 || host.observations != 2 {
		t.Fatalf("unchanged staged manifest was not a read-only witness: %v", err)
	}
	witness := exchange.terminal
	attempt.ID, attempt.Number, attempt.AssignedAt = ids.New(ids.KindAttempt), 3, witness.FinishedAt.Add(time.Second)
	grant, err := ingressexecution.EncodeRestoredPrivateEdgePruneCompletionGrant(attempt, witness, plan)
	if err != nil {
		t.Fatal(err)
	}
	exchange.grant = proto.CloneOf(grant)
	// The wrong result digest in the witness leaves the requested Start identity intact.
	exchange.grant.WitnessAttempt = bytes.ReplaceAll(exchange.grant.WitnessAttempt,
		[]byte(witness.Result.SHA256), []byte(strings.Repeat("0", 64)))
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), attempt, plan, exchange); err == nil ||
		host.writes != 0 {
		t.Fatalf("altered terminal witness granted completion: %v", err)
	}
	exchange.grant, exchange.reconcile = grant, true
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), attempt, plan, exchange); err == nil ||
		host.writes != 0 {
		t.Fatalf("reconciled Start reused completion permission: %v", err)
	}
	exchange.reconcile = false
	if err := executor.RunRestoredPrivateEdgePrune(t.Context(), attempt, plan, exchange); err != nil {
		t.Fatal(err)
	}
	_, completed, err := ingressexecution.DecodeReport(exchange.report, attempt.Executor)
	if err != nil || completed.Result != ingressexecution.RestoredPrivateEdgePruned ||
		completed.ValidateForRestoredPrivateEdgePrune(
			plan,
		) != nil || host.writes != 1 || host.observations != 2 || host.ordinary != 0 {
		t.Fatalf("explicit completion did not exclusively publish the prune: %v", err)
	}
}

type pruneTestHost struct {
	next                           ingressexecution.PrivateEdgeObservation
	writes, observations, ordinary int
	inspectStaged                  bool
}

func (host *pruneTestHost) Apply(context.Context, ingressexecution.Plan) (ingressexecution.Report, error) {
	host.ordinary++
	return ingressexecution.Report{}, errors.New("unexpected Caddy Apply")
}

func (host *pruneTestHost) Observe(ctx context.Context, plan ingressexecution.Plan) (ingressexecution.Report, error) {
	return host.Apply(ctx, plan)
}

func (host *pruneTestHost) Recover(ctx context.Context, plan ingressexecution.Plan) (ingressexecution.Report, error) {
	return host.Apply(ctx, plan)
}

func (host *pruneTestHost) PruneRestoredPrivateEdge(context.Context, ingressexecution.RestoredPrivateEdgePrune) (
	ingressexecution.PrivateEdgeObservation, error,
) {
	host.writes++
	return host.next, nil
}

func (host *pruneTestHost) InspectRestoredPrivateEdgePrune(
	_ context.Context,
	capture ingressexecution.RestoredPrivateEdgePrune,
) (
	ingressexecution.PrivateEdgeObservation, error,
) {
	host.observations++
	if host.inspectStaged {
		return capture.Observed, nil
	}
	return host.next, nil
}

var errPruneResponseLost = errors.New("fixture response lost")

type pruneTestExchange struct {
	journal                              *agentworkjournal.Journal
	attempt                              workexecution.Attempt
	report                               *agentpb.PublicIngressResultRequest
	grant                                *agentpb.RestoredPrivateEdgePruneCompletionGrant
	terminal                             workexecution.Attempt
	rejectStart, reconcile, loseResponse bool
}

func (exchange *pruneTestExchange) StartAttempt(
	_ context.Context,
	attempt workexecution.Attempt,
) (*agentpb.WorkStartAck, error) {
	if exchange.rejectStart {
		return nil, errors.New("fixture Start denied")
	}
	exchange.attempt = attempt
	exchange.attempt.StartedAt = &attempt.AssignedAt
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.WorkStartAck{
		Attempt:   identity,
		StartedAt: timestamppb.New(attempt.AssignedAt),
		Reconcile: exchange.reconcile, RestoredPrivateEdgePruneCompletion: exchange.grant,
	}, nil
}

func (exchange *pruneTestExchange) ReportPublicIngress(
	ctx context.Context,
	report *agentpb.PublicIngressResultRequest,
	stage ingressexecution.FailureStage,
) error {
	if stage != "" {
		return errors.New("prune attempted to send an ingress activation diagnostic")
	}
	exchange.report = report
	request := &agentpb.AgentMessage{
		Payload: &agentpb.AgentMessage_PublicIngressResultRequest{PublicIngressResultRequest: report},
	}
	if _, err := exchange.journal.PrepareTerminalDelivery(ctx, request); err != nil {
		return err
	}
	if exchange.loseResponse {
		return errPruneResponseLost
	}
	attempt := exchange.attempt
	_, result, err := ingressexecution.DecodeReport(report, attempt.Executor)
	if err != nil {
		return err
	}
	evidence, err := ingressexecution.ResultReference(attempt, result)
	if err != nil {
		return err
	}
	finished := attempt.AssignedAt.Add(time.Second)
	attempt.Outcome, attempt.Result, attempt.FinishedAt = workexecution.Succeeded, &evidence, &finished
	if result.Result == ingressexecution.RestoredPrivateEdgeStaged || result.Result == ingressexecution.Uncertain {
		attempt.Outcome = workexecution.Failed
	}
	exchange.terminal = attempt
	ack, err := ingressexecution.EncodeAcknowledgement(attempt)
	if err != nil {
		return err
	}
	return exchange.journal.AcknowledgeTerminalDelivery(
		ctx,
		request,
		&agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_PublicIngressResultAck{PublicIngressResultAck: ack},
		},
	)
}

func pruneRuntimeFixture(
	t *testing.T,
) (ingressexecution.RestoredPrivateEdgePrunePlan, workexecution.Attempt, ingressexecution.PrivateEdgeObservation) {
	t.Helper()
	source := ingressexecution.Receipt{
		RuntimeID: strings.Repeat("a", 64),
		Revision:  1,
		Digest:    "sha256:" + strings.Repeat("b", 64),
	}
	incumbent := ingressexecution.PrivateEdgePublication{
		Capture: source, RouteKey: strings.Repeat("c", 64), Endpoint: netip.MustParseAddrPort("10.1.0.2:443"),
		OriginName: "origin.gp.test", OriginSPKI: [32]byte{1},
		Origin: ingressexecution.PrivateOriginRoute{Token: [32]byte{1}, Revision: 1, Host: "app.gp.test", Path: "/*",
			ReleaseID: ids.New(ids.KindDeployment), ProxyDigest: strings.Repeat("d", 64),
			Workload: netip.MustParseAddrPort("10.2.0.2:8080"), Serving: true},
	}
	candidate := incumbent
	candidate.Capture.Revision++
	candidate.Origin.ReleaseID = ids.New(ids.KindDeployment)
	candidate.Origin.Token[0]++
	original := ingressexecution.PrivateEdgeManifest{
		Generation:   1,
		Publications: []ingressexecution.PrivateEdgePublication{incumbent},
	}
	previous, err := original.Observation()
	if err != nil {
		t.Fatal(err)
	}
	staged := ingressexecution.PrivateEdgeManifest{
		Generation:   2,
		Publications: []ingressexecution.PrivateEdgePublication{incumbent, candidate},
	}
	observed, err := staged.Observation()
	if err != nil {
		t.Fatal(err)
	}
	witness := ingressexecution.RestoredCandidateDrain{Source: source, Candidate: candidate.Capture,
		RouteKey: incumbent.RouteKey, Host: incumbent.Origin.Host, Path: incumbent.Origin.Path,
		SourceReleaseID: incumbent.Origin.ReleaseID, CandidateReleaseID: candidate.Origin.ReleaseID,
		Process: [16]byte{1}, Manifest: observed}
	plan := ingressexecution.RestoredPrivateEdgePrunePlan{HostID: ids.New(ids.KindHost), TaskID: ids.New(ids.KindTask),
		Capture: ingressexecution.RestoredPrivateEdgePrune{
			Source: source, Candidate: candidate.Capture, Original: original,
			Staged: ingressexecution.PrivateEdgeUpdate{
				PreviousGeneration: previous.Generation,
				PreviousDigest:     previous.Digest,
				Manifest:           staged,
			},
			Observed: observed, Selected: []ingressexecution.PrivateEdgePublication{incumbent},
			SourceReleaseID: witness.SourceReleaseID, CandidateReleaseID: witness.CandidateReleaseID, Process: witness.Process,
			Drain: []ingressexecution.RestoredCandidateDrainEvidence{{Witness: witness}},
		}}
	digest, err := plan.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	update, err := ingressexecution.PruneRestoredPrivateEdge(plan.Capture)
	if err != nil {
		t.Fatal(err)
	}
	next, err := update.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	return plan, workexecution.Attempt{ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem),
		TaskID: plan.TaskID, Number: 1, Direction: workexecution.Forward, AssignedAt: now, Deadline: now.Add(time.Minute),
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: plan.HostID,
			AgentID: ids.New(
				ids.KindAgent,
			), Generation: 1}, Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest}}, next
}
