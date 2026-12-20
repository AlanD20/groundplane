package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresOriginalExchangeBindsScopeActionAndAck(t *testing.T) {
	t.Parallel()
	scope, wire := managedPostgresOriginalScopeFixture(t)
	type admission struct {
		ObservedAt time.Time `json:"observed_at"`
	}
	body := admission{ObservedAt: scope.Forward.Deadline.Add(time.Minute)}
	request, err := EncodeManagedPostgresOriginalRequest(wire, ManagedPostgresOriginalStartGrant, body)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenManagedPostgresOriginalRequest(request, scope.Replacement)
	if err != nil || !workexecution.SameAssignment(opened.Forward, scope.Forward) ||
		!opened.Forward.StartedAt.Equal(*scope.Forward.StartedAt) || opened.Fence != scope.Fence ||
		opened.FenceRevision != scope.FenceRevision || opened.PhaseRevision != scope.PhaseRevision {
		t.Fatalf("valid recovery scope changed in transfer: %v", err)
	}
	decoded, err := DecodeManagedPostgresOriginalBody[admission](request.Body)
	if err != nil || decoded != body {
		t.Fatalf("valid typed request did not reopen: %v", err)
	}
	for _, corrupt := range []string{
		strings.TrimSuffix(string(request.Body), "}") + ",\"foreign\":true}",
		strings.TrimSuffix(string(request.Body), "}") + ",\"observed_at\":\"2026-01-01T00:00:00Z\"}",
		strings.Replace(string(request.Body), ":", ": ", 1),
	} {
		if _, err := DecodeManagedPostgresOriginalBody[admission]([]byte(corrupt)); err == nil {
			t.Fatal("accepted a noncanonical or foreign action body")
		}
	}
	if _, err := EncodeManagedPostgresOriginalRequest(wire, ManagedPostgresOriginalStartGrant, (*admission)(nil)); err == nil {
		t.Fatal("accepted a null admission body")
	}
	ack, err := EncodeManagedPostgresOriginalAck(request, scope.PhaseRevision+1, body, nil)
	if err != nil {
		t.Fatal(err)
	}
	if revision, err := OpenManagedPostgresOriginalAck(ack, request, scope.Replacement); err != nil ||
		revision != scope.PhaseRevision+1 {
		t.Fatalf("exact authorization could not be acknowledged: %v", err)
	}
	other := proto.CloneOf(request)
	other.Action = ManagedPostgresOriginalPolicyGrant
	if _, err := OpenManagedPostgresOriginalAck(ack, other, scope.Replacement); err == nil {
		t.Fatal("accepted a different action acknowledgement")
	}
	stale := proto.CloneOf(ack)
	stale.Revision = scope.PhaseRevision
	if _, err := OpenManagedPostgresOriginalAck(stale, request, scope.Replacement); err == nil {
		t.Fatal("accepted an earlier cutover phase as recovery admission")
	}
	foreign := scope.Replacement
	foreign.Generation++
	if _, err := OpenManagedPostgresOriginalRequest(request, foreign); err == nil {
		t.Fatal("opened another Agent generation")
	}
	wrong := proto.CloneOf(request)
	wrong.Scope.Fence.ExitCode = nil
	if _, err := OpenManagedPostgresOriginalRequest(wrong, scope.Replacement); err == nil {
		t.Fatal("accepted a fence without an explicit clean exit")
	}
	report, err := EncodeManagedPostgresOriginalRequest(wire, ManagedPostgresOriginalRetired, body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeManagedPostgresOriginalAck(report, scope.PhaseRevision+1, body, nil); err == nil {
		t.Fatal("treated a retirement result as another admission")
	}
	unrelated := &agentpb.BackingChangeManagedPostgresOriginalDelivery{
		Scope: wire,
		Stage: ManagedPostgresOriginalRestorePolicy,
	}
	if _, err := EncodeManagedPostgresOriginalAck(report, scope.PhaseRevision+1, nil, unrelated); err == nil {
		t.Fatal("skipped original restart from the retirement acknowledgement")
	}
}

func TestManagedPostgresOriginalScopeRejectsWrongPhysicalCutover(t *testing.T) {
	t.Parallel()
	scope, _ := managedPostgresOriginalScopeFixture(t)
	_, _, bound, _ := interruptedManagedEndpointFixture(t)
	bound.Attempt = scope.Forward
	bound.Plan.Operation = backingchange.RestoreInstance
	bound.StartedPostgresCandidate, bound.StartedPostgresDispatchRevision = nil, 0
	candidate := DormantBackingCandidate{}
	bound.VerifiedPostgresCandidate = &candidate
	bound.ManagedPredecessor.Primary.ContainerID = scope.Fence.ContainerID
	bound.ManagedPredecessor.Primary.StartedAt = scope.Fence.StartedAt
	bound.ManagedPredecessor.PrimaryStorage = scope.Fence.Storage
	bound.Cutover.Receipts = []backingchange.Receipt{
		{Effect: backingchange.Effect{Step: backingchange.VerifyCandidate}},
		{Effect: backingchange.Effect{Step: backingchange.FenceOriginal}},
	}
	bound.Cutover.Pending, bound.PendingGrantRevision = nil, 0
	scope.PhaseRevision = scope.FenceRevision
	if !scope.matchesAssignment(bound) {
		t.Fatal("rejected a matching committed fence at checkpoint 4")
	}
	bound.ManagedPredecessor.PrimaryStorage.Inode++
	if scope.matchesAssignment(bound) {
		t.Fatal("accepted a different retained predecessor inode")
	}
	bound.ManagedPredecessor.PrimaryStorage.Inode--
	scope.PhaseRevision++
	bound.PendingGrantRevision = scope.PhaseRevision
	bound.Cutover.Pending = &backingchange.Effect{Step: backingchange.VerifyFinalData, Sequence: 3}
	if !scope.matchesAssignment(bound) {
		t.Fatal("rejected a matching pending final-data check")
	}
	bound.Cutover.Pending.Step = backingchange.EnableCandidate
	if scope.matchesAssignment(bound) {
		t.Fatal("accepted an EnableCandidate grant without committed final data")
	}
	bound.Cutover.Receipts = append(
		bound.Cutover.Receipts,
		backingchange.Receipt{Effect: backingchange.Effect{Step: backingchange.VerifyFinalData}},
	)
	bound.Cutover.Pending.Sequence = 4
	if !scope.matchesAssignment(bound) {
		t.Fatal("rejected an exact pending EnableCandidate checkpoint with no started candidate")
	}
	bound.StartedPostgresDispatchRevision = scope.PhaseRevision + 1
	if scope.matchesAssignment(bound) {
		t.Fatal("treated a consumed candidate Start as unused")
	}
}

func managedPostgresOriginalScopeFixture(
	t *testing.T,
) (ManagedPostgresOriginalScope, *agentpb.BackingChangeManagedPostgresOriginalScope) {
	t.Helper()
	forward, preflight, _, _ := postgresRollbackWireFixture(t)
	replacement := forward.Executor
	replacement.Generation++
	fence := preflight.Original
	fence.StartedAt = forward.StartedAt.Add(-time.Hour)
	fence.FinishedAt = forward.StartedAt.Add(time.Second)
	scope := ManagedPostgresOriginalScope{Forward: forward, Replacement: replacement,
		CandidateGrantRevision: 10, VerifiedRevision: 15, FenceRevision: 20, PhaseRevision: 21, Fence: fence}
	wire, err := encodeManagedPostgresOriginalScope(scope)
	if err != nil {
		t.Fatal(err)
	}
	return scope, wire
}
