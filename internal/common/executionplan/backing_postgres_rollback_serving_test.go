package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresRollbackServingAckBindsTheExactPairAndDistinctProofs(t *testing.T) {
	t.Parallel()
	attempt, preflight, fence, original := postgresRollbackWireFixture(t)
	started := original.ObservedAt.Add(2 * time.Second)
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	report := PostgresRollbackServingReport{
		StartedRevision: original.FenceRevision + 3, Candidate: fence.Candidate, Primary: true,
		ObservedAt: started.Add(
			3 * time.Second,
		), CheckedAt: started.Add(time.Second), PostmasterStartedAt: started.Truncate(time.Microsecond),
		StableAlias: backingendpoint.New(ids.New(ids.KindService)), NetworkName: network, ServerVersion: "16.12",
		Original: PostgresRollbackStartedRuntime{
			ContainerID:    original.Original.ContainerID,
			LocalImageID:   original.OriginalImageID,
			ArtifactSHA256: original.OriginalArtifactSHA256,
			Storage:        original.Original.Storage,
			NetworkID:      preflight.Serving.NetworkID,
			EndpointID:     strings.Repeat("1", 64),
			Address:        "10.0.4.4",
			StartedAt:      started,
		},
	}
	wire, err := EncodePostgresRollbackServingReport(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	gotAttempt, gotReport, err := DecodePostgresRollbackServingReport(wire, attempt.Executor)
	if err != nil || gotReport != report || !workexecution.SameAssignment(gotAttempt, attempt) {
		t.Fatalf("serving report changed in transport: %+v %v", gotReport, err)
	}
	receipt := PostgresRollbackServingReceipt{
		Revision:      report.StartedRevision + 1,
		RecordedAt:    report.ObservedAt.Add(time.Millisecond),
		EndpointProof: workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("6", 64)},
		ServingProof:  workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("7", 64)},
	}
	ack, err := EncodePostgresRollbackServingAck(wire, receipt)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresRollbackServingAck(ack, wire); err != nil || got != receipt {
		t.Fatalf("serving ACK lost one of its exact proofs: %+v %v", got, err)
	}
	for _, mutate := range []func(*agentpb.BackingChangePostgresRollbackServingAck){
		func(value *agentpb.BackingChangePostgresRollbackServingAck) {
			value.ReceiptRevision = report.StartedRevision
		},
		func(value *agentpb.BackingChangePostgresRollbackServingAck) {
			value.Accepted.Original.EndpointId = strings.Repeat("2", 64)
		},
		func(value *agentpb.BackingChangePostgresRollbackServingAck) {
			value.Accepted.Attempt.AttemptId = ids.New(ids.KindAttempt)
		},
		func(value *agentpb.BackingChangePostgresRollbackServingAck) {
			value.ServingProof = proto.CloneOf(value.EndpointProof)
		},
		func(value *agentpb.BackingChangePostgresRollbackServingAck) {
			value.EndpointProof.InputId = ids.New(ids.KindPlan)
		},
		func(value *agentpb.BackingChangePostgresRollbackServingAck) {
			value.RecordedAtUnixNano = report.ObservedAt.Add(-time.Millisecond).UnixNano()
		},
	} {
		changed := proto.CloneOf(ack)
		mutate(changed)
		if _, err := OpenPostgresRollbackServingAck(changed, wire); err == nil {
			t.Fatalf("accepted modified serving ACK: %v", changed)
		}
	}
	for _, mutate := range []func(*agentpb.BackingChangePostgresRollbackServingReport){
		func(value *agentpb.BackingChangePostgresRollbackServingReport) { value.Primary = false },
		func(value *agentpb.BackingChangePostgresRollbackServingReport) {
			value.StableAlias = "external.example"
		},
		func(value *agentpb.BackingChangePostgresRollbackServingReport) { value.Candidate.ExitCode = nil },
		func(value *agentpb.BackingChangePostgresRollbackServingReport) {
			value.PostmasterStartedAtUnixNano = started.Add(-time.Second).UnixNano()
		},
		func(value *agentpb.BackingChangePostgresRollbackServingReport) {
			value.CheckedAtUnixNano = value.ObservedAtUnixNano + 1
		},
	} {
		changed := proto.CloneOf(wire)
		mutate(changed)
		if _, _, err := DecodePostgresRollbackServingReport(changed, attempt.Executor); err == nil {
			t.Fatalf("accepted malformed serving proof: %v", changed)
		}
	}
}
