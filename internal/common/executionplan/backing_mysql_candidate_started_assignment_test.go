package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLStartedAssignmentPreservesTheExactCommittedEndpoint(t *testing.T) {
	assignment, cutover := mySQLStartedAssignmentFixture(t)
	want := assignment.GetVerifiedMysqlStarted().GetReport()
	opened, err := openMySQLStartedAssignment(assignment, cutover, true)
	if err != nil || opened == nil || opened.Receipt != cutover.Receipts[3] || opened.ReceiptRevision != 46 ||
		opened.Observation.EndpointID != want.GetEndpointId() || opened.Observation.DispatchRevision != want.GetDispatchRevision() {
		t.Fatalf("the same-attempt projection lost its exact endpoint or native receipt: %+v %v", opened, err)
	}
	for _, edit := range []func(*agentpb.BackingChangeAssignment){
		func(value *agentpb.BackingChangeAssignment) { value.VerifiedMysqlStarted = nil },
		func(value *agentpb.BackingChangeAssignment) { value.Attempt.AttemptId = ids.New(ids.KindAttempt) },
		func(value *agentpb.BackingChangeAssignment) { value.VerifiedMysqlStarted.Report.Address = "10.1.1.3" },
		func(value *agentpb.BackingChangeAssignment) { value.VerifiedMysqlFinalData.Report.Entries++ },
	} {
		mismatch := proto.CloneOf(assignment)
		edit(mismatch)
		if got, err := openMySQLStartedAssignment(mismatch, cutover, true); err == nil || got != nil {
			t.Fatal("foreign or missing started transcript could resume cutover")
		}
	}
	early := cutover
	early.Receipts = early.Receipts[:3]
	if _, err := openMySQLStartedAssignment(assignment, early, true); err == nil {
		t.Fatal("a stage-three assignment carried a started transcript without its commit")
	}
	if _, err := openMySQLStartedAssignment(assignment, cutover, false); err == nil {
		t.Fatal("another engine accepted MySQL started evidence")
	}
}

func mySQLStartedAssignmentFixture(t *testing.T) (*agentpb.BackingChangeAssignment, backingchange.Cutover) {
	t.Helper()
	bound, attempt, fence, candidate := mySQLFenceCandidateWireFixture(t)
	fenceReceipt := backingchange.Receipt{Effect: fence, Observed: fence.Target,
		Proof: workexecution.Input{ID: bound.Plan.ID, SHA256: strings.Repeat("a", 64)}}
	progress, err := bound.Cutover.Acknowledge(bound.Plan, fenceReceipt)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Begin(bound.Plan)
	if err != nil {
		t.Fatal(err)
	}
	finalScope, err := EncodeMySQLFinalDataScope(attempt, *progress.Pending, 42)
	if err != nil {
		t.Fatal(err)
	}
	frozen := MySQLFinalDataObservation{
		Candidate: candidate.Dormant, ConsumerDockerID: strings.Repeat("b", 64),
		Storage: backingchange.MySQLFenceStorage{
			Device:     candidate.Dormant.DataDevice,
			Inode:      candidate.Dormant.DataInode,
			ServerUUID: candidate.Adopted.GetServerUuid(),
		},
		CatalogSHA256: [32]byte(
			bound.Artifact.GetArchive().GetCatalogInventorySha256(),
		), TreeSHA256: [32]byte(candidate.Adopted.GetTreeSha256()),
		Bytes: candidate.Adopted.GetBytes(), Entries: candidate.Adopted.GetEntries(),
	}
	finalReport, err := EncodeMySQLFinalDataReport(finalScope, MySQLFinalDataReport{
		ObservedAt: candidate.GrantedAt.Add(
			time.Second,
		), Artifact: *bound.Plan.RestoreArtifact, FenceProof: fenceReceipt.Proof, Observation: frozen,
	})
	if err != nil {
		t.Fatal(err)
	}
	finalReceipt := backingchange.Receipt{Effect: *progress.Pending, Observed: progress.Pending.Target,
		Proof: workexecution.Input{ID: bound.Plan.ID, SHA256: strings.Repeat("b", 64)}}
	finalAck, err := EncodeMySQLFinalDataAck(finalReport, finalReceipt, 43)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Acknowledge(bound.Plan, finalReceipt)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Begin(bound.Plan)
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	report, err := EncodeMySQLCandidateStartedReport(attempt, MySQLCandidateStartedWireObservation{
		Intent: MySQLCandidateStartWireIntent{
			Grant:          *progress.Pending,
			GrantRevision:  44,
			FinalDataProof: finalReceipt.Proof,
			Candidate:      frozen,
		},
		DispatchRevision: 45, StartedAt: candidate.GrantedAt.Add(2 * time.Second), ObservedAt: candidate.GrantedAt.Add(3 * time.Second),
		Network: network, EndpointID: strings.Repeat("c", 64), Address: "10.1.1.2",
	})
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.Receipt{Effect: *progress.Pending, Observed: progress.Pending.Target,
		Proof: workexecution.Input{ID: bound.Plan.ID, SHA256: strings.Repeat("d", 64)}}
	ack, err := EncodeMySQLCandidateStartedAck(report, receipt, 46)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Acknowledge(bound.Plan, receipt)
	if err != nil {
		t.Fatal(err)
	}
	return &agentpb.BackingChangeAssignment{
		Attempt:                report.GetIntent().GetAttempt(),
		VerifiedMysqlFinalData: &agentpb.BackingChangeMySQLCommittedFinalData{Report: finalReport, Ack: finalAck},
		VerifiedMysqlStarted:   &agentpb.BackingChangeMySQLCommittedStarted{Report: report, Ack: ack},
	}, progress
}
