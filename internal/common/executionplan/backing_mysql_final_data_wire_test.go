package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLFinalDataWireBindsTheOriginalFenceAndExactReceipt(t *testing.T) {
	bound, attempt, fence, candidate := mySQLFenceCandidateWireFixture(t)
	fenceScope, err := EncodeMySQLFenceCandidateRequest(attempt, fence, bound.PendingGrantRevision)
	if err != nil {
		t.Fatal(err)
	}
	candidateWire, err := EncodeMySQLFenceCandidateDelivery(
		fenceScope,
		attempt,
		fence,
		bound.PendingGrantRevision,
		candidate,
	)
	if err != nil {
		t.Fatal(err)
	}
	const consumer = "3333333333333333333333333333333333333333333333333333333333333333"
	at := candidate.GrantedAt.Add(time.Minute)
	fenceReport, err := EncodeMySQLFenceReport(fenceScope, MySQLFenceObservation{ObservedAt: at,
		Absence: &backingchange.MySQLFenceAbsence{
			ProjectID: bound.Plan.BackingProject, EnvironmentID: bound.Plan.Environment, ServiceID: bound.Plan.Service,
			ConsumerNetworkID: ids.New(
				ids.KindNetwork,
			), ConsumerDockerID: consumer, DormantCandidateID: candidate.Dormant.ContainerID,
			ObservedVolumeIDs: []string{candidate.Dormant.DataVolumeID},
		}})
	if err != nil {
		t.Fatal(err)
	}
	fenceReceipt := backingchange.Receipt{Effect: fence, Observed: fence.Target,
		Proof: workexecution.Input{ID: bound.Plan.ID, SHA256: strings.Repeat("c", 64)}}
	fenceAck, err := EncodeMySQLFenceReceiptAck(fenceReport, fenceReceipt, fenceScope.GetGrantRevision()+1)
	if err != nil {
		t.Fatal(err)
	}
	progress, err := bound.Cutover.Acknowledge(bound.Plan, fenceReceipt)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Begin(bound.Plan)
	if err != nil {
		t.Fatal(err)
	}
	effect, revision := *progress.Pending, fenceAck.GetReceiptRevision()+1
	scope, err := EncodeMySQLFinalDataScope(attempt, effect, revision)
	if err != nil {
		t.Fatal(err)
	}
	delivery := &agentpb.BackingChangeMySQLFinalDataDelivery{
		Scope:       scope,
		Candidate:   candidateWire,
		FenceReport: fenceReport,
		FenceAck:    fenceAck,
	}
	proof, err := OpenMySQLFinalDataDelivery(delivery, bound, attempt, effect, revision, at)
	if err != nil || proof.Dormant != candidate.Dormant {
		t.Fatalf("the exact fence and adopted candidate could not be reopened: %v", err)
	}
	wrong := proto.CloneOf(delivery)
	wrong.FenceReport.GetAbsence().ConsumerDockerId = strings.Repeat("4", 64)
	if _, err := OpenMySQLFinalDataDelivery(wrong, bound, attempt, effect, revision, at); err == nil {
		t.Fatal("the final-data delivery trusted an altered prior fence")
	}
	report, err := EncodeMySQLFinalDataReport(
		scope,
		MySQLFinalDataReport{ObservedAt: at, Artifact: *bound.Plan.RestoreArtifact, FenceProof: fenceReceipt.Proof,
			Observation: MySQLFinalDataObservation{Candidate: proof.Dormant, ConsumerDockerID: consumer,
				Storage: backingchange.MySQLFenceStorage{
					Device:     proof.Dormant.DataDevice,
					Inode:      proof.Dormant.DataInode,
					ServerUUID: proof.Adopted.GetServerUuid(),
				},
				CatalogSHA256: [32]byte(
					bound.Artifact.GetArchive().GetCatalogInventorySha256(),
				), TreeSHA256: [32]byte(proof.Adopted.GetTreeSha256()),
				Bytes: proof.Adopted.GetBytes(), Entries: proof.Adopted.GetEntries(),
			}},
	)
	if err != nil {
		t.Fatal(err)
	}
	expected := backingchange.Receipt{Effect: effect, Observed: effect.Target,
		Proof: workexecution.Input{ID: bound.Plan.ID, SHA256: strings.Repeat("d", 64)}}
	ack, err := EncodeMySQLFinalDataAck(report, expected, revision+1)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		receipt, err := DecodeMySQLFinalDataAck(ack, report)
		if err != nil || receipt != expected {
			t.Fatalf("the same committed acknowledgement could not be replayed: %v", err)
		}
	}
	changedReport := proto.CloneOf(report)
	changedReport.Entries++
	if _, err := DecodeMySQLFinalDataAck(ack, changedReport); err == nil {
		t.Fatal("another report could steal the original native receipt")
	}
}
