package ingressexecution

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

// SVC-15. The staged representation may only be pruned through the exact
// sealed assignment, reporting the unchanged incumbent and next manifest.
func TestRestoredPruneWireRejectsMixedPlanAndChangedEvidence(t *testing.T) {
	plan := RestoredPrivateEdgePrunePlan{
		HostID: ids.New(ids.KindHost), TaskID: ids.New(ids.KindTask), Capture: restoredPruneFixture(t),
	}
	digest, err := plan.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem), TaskID: plan.TaskID,
		Number: 1, Direction: workexecution.Forward, AssignedAt: now, Deadline: now.Add(time.Minute),
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: plan.HostID,
			AgentID: ids.New(ids.KindAgent), Generation: 1},
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest},
	}
	message, err := EncodeRestoredPrivateEdgePruneAssignment(attempt, plan)
	if err != nil {
		t.Fatal(err)
	}
	opened, roundTrip, err := DecodeRestoredPrivateEdgePruneAssignment(message, attempt.Executor)
	if err != nil || !workexecution.SameAssignment(opened, attempt) ||
		roundTrip.Capture.Observed != plan.Capture.Observed {
		t.Fatalf("prune lost its exact native input: %v", err)
	}
	if _, _, err := DecodeAssignment(message, attempt.Executor); err == nil {
		t.Fatal("ordinary public ingress accepted a prune assignment")
	}
	mixed := proto.CloneOf(message)
	mixed.HostId = plan.HostID
	if _, _, err := DecodeRestoredPrivateEdgePruneAssignment(mixed, attempt.Executor); err == nil {
		t.Fatal("prune accepted competing ordinary envelope authority")
	}
	foreign := plan
	foreign.HostID = ids.New(ids.KindHost)
	foreignBytes, err := foreign.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	mixed = proto.CloneOf(message)
	mixed.RestoredPrivateEdgePrune.CanonicalPlan = foreignBytes
	if _, _, err := DecodeRestoredPrivateEdgePruneAssignment(mixed, attempt.Executor); err == nil {
		t.Fatal("prune followed a different Host and input")
	}
	update, err := PruneRestoredPrivateEdge(plan.Capture)
	if err != nil {
		t.Fatal(err)
	}
	next, err := update.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	result := Report{Result: RestoredPrivateEdgePruned, Receipt: &plan.Capture.Source, PrivateEdge: &next}
	request, err := EncodeReport(attempt, result)
	if err != nil {
		t.Fatal(err)
	}
	_, report, err := DecodeReport(request, attempt.Executor)
	if err != nil || report.ValidateForRestoredPrivateEdgePrune(plan) != nil ||
		report.ValidateFor(privateEdgeWirePlan()) == nil {
		t.Fatalf("prune did not keep its exclusive result: %v", err)
	}
	wrongReceipt := report
	wrongReceipt.Receipt = &plan.Capture.Candidate
	if wrongReceipt.ValidateForRestoredPrivateEdgePrune(plan) == nil {
		t.Fatal("prune settled with a changed active receipt")
	}
	next.Digest = "sha256:" + strings.Repeat("0", 64)
	result.PrivateEdge = &next
	if result.ValidateForRestoredPrivateEdgePrune(plan) == nil {
		t.Fatal("prune settled with a different manifest")
	}
}
