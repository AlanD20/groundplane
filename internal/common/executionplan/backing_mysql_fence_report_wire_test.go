package executionplan

import (
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestMySQLFenceReportReceiptBindsExactProofAndNativeEffect(t *testing.T) {
	bound, started, effect, candidate := mySQLFenceCandidateWireFixture(t)
	const revision = 38
	scope, err := EncodeMySQLFenceCandidateRequest(started, effect, revision)
	if err != nil {
		t.Fatal(err)
	}
	stamp := candidate.GrantedAt.Add(4 * time.Second)
	absence := &backingchange.MySQLFenceAbsence{
		ProjectID: bound.Plan.BackingProject, EnvironmentID: bound.Plan.Environment, ServiceID: bound.Plan.Service,
		ConsumerNetworkID: ids.New(ids.KindNetwork), ConsumerDockerID: strings.Repeat("3", 64),
		DormantCandidateID: candidate.Dormant.ContainerID, ObservedVolumeIDs: []string{candidate.Dormant.DataVolumeID},
	}
	report, err := EncodeMySQLFenceReport(scope, MySQLFenceObservation{ObservedAt: stamp, Absence: absence})
	if err != nil {
		t.Fatal(err)
	}
	proof, err := DecodeMySQLFenceReport(report)
	if err != nil || proof.Absence == nil || proof.Absence.DormantCandidateID != absence.DormantCandidateID ||
		proof.Absence.ObservedVolumeIDs[0] != absence.ObservedVolumeIDs[0] {
		t.Fatalf("the authenticated absent original lost its exact census: %v", err)
	}
	receipt := backingchange.Receipt{Effect: effect, Observed: effect.Target,
		Proof: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("5", 64)}}
	ack, err := EncodeMySQLFenceReceiptAck(report, receipt, revision+1)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeMySQLFenceReceiptAck(ack, report)
	if err != nil || got != receipt {
		t.Fatalf("controller did not acknowledge the exact native effect and report: %v", err)
	}
	tampered := proto.CloneOf(report)
	tampered.GetAbsence().ConsumerDockerId = strings.Repeat("f", 64)
	if _, err := DecodeMySQLFenceReceiptAck(ack, tampered); err == nil {
		t.Fatal("foreign census could reuse another receipt")
	}
	ack.ReceiptRevision = revision
	if _, err := DecodeMySQLFenceReceiptAck(ack, report); err == nil {
		t.Fatal("receipt did not require a separate native commit")
	}
}

func TestMySQLFencePresentReportRejectsUncleanStopOrMissingProof(t *testing.T) {
	_, started, effect, candidate := mySQLFenceCandidateWireFixture(t)
	scope, err := EncodeMySQLFenceCandidateRequest(started, effect, 38)
	if err != nil {
		t.Fatal(err)
	}
	result := MySQLFenceObservation{
		ObservedAt: candidate.GrantedAt.Add(4 * time.Second),
		Present: &backingchange.MySQLFencePresent{
			ContainerID: strings.Repeat(
				"f",
				64,
			), Status: "exited", RestartDisabled: true, StartedAt: candidate.GrantedAt.Add(-time.Hour),
			FinishedAt: candidate.GrantedAt.Add(time.Second),
			Storage: backingchange.MySQLFenceStorage{
				Device:     5,
				Inode:      11,
				ServerUUID: "11111111-2222-3333-4444-555555555555",
			},
			EngineLogPrefix: backingchange.MySQLFenceLogPrefix{
				Size:   120,
				SHA256: sha256.Sum256([]byte("retained engine log")),
			},
			EngineShutdownSHA256: sha256.Sum256([]byte("durable MySQL shutdown")),
		},
	}
	report, err := EncodeMySQLFenceReport(scope, result)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeMySQLFenceReport(report)
	if err != nil || decoded.Present == nil || *decoded.Present != *result.Present {
		t.Fatalf("the clean stop proof changed in transport: %v", err)
	}
	for _, change := range []func(*backingchange.MySQLFencePresent){
		func(p *backingchange.MySQLFencePresent) { p.ExitCode = 137 },
		func(p *backingchange.MySQLFencePresent) { p.RestartDisabled = false },
		func(p *backingchange.MySQLFencePresent) { p.EngineShutdownSHA256 = p.EngineLogPrefix.SHA256 },
		func(p *backingchange.MySQLFencePresent) { p.EngineLogPrefix = backingchange.MySQLFenceLogPrefix{} },
	} {
		next, present := result, *result.Present
		change(&present)
		next.Present = &present
		if _, err := EncodeMySQLFenceReport(scope, next); err == nil {
			t.Fatal("wire admitted an incomplete or unclean MySQL original fence")
		}
	}
}
