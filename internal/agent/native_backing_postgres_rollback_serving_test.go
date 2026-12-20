package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativePostgresRollbackServingRoutesOnlyTheExactReceipt(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	_, progress, preflight := nativeRollbackTransportFixture(t, assigned)
	attempt.Input, attempt.StartedAt = progress.Plan, &assigned
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := assigned.Add(10 * time.Millisecond)
	report := executionplan.PostgresRollbackServingReport{
		StartedRevision: 42, Primary: true, StableAlias: backingendpoint.New(ids.New(ids.KindService)),
		NetworkName: preflight.Serving.Network, ServerVersion: "16.12", PostmasterStartedAt: started.Truncate(time.Microsecond),
		CheckedAt: started.Add(time.Millisecond), ObservedAt: started.Add(2 * time.Millisecond),
		Original: executionplan.PostgresRollbackStartedRuntime{ContainerID: preflight.Original.ContainerID,
			LocalImageID: "sha256:" + strings.Repeat("f", 64), ArtifactSHA256: strings.Repeat("e", 64),
			NetworkID: preflight.Serving.NetworkID, EndpointID: strings.Repeat("b", 64), Address: "10.34.0.5",
			StartedAt: started, Storage: preflight.Original.Storage},
		Candidate: executionplan.PostgresRollbackFencedRuntime{ContainerID: preflight.Serving.Prepared.ContainerID,
			StartedAt: preflight.Serving.StartedAt, FinishedAt: preflight.ObservedAt,
			Storage: backingchange.PostgresStorageIdentity{
				Device: preflight.Serving.Prepared.DataDevice,
				Inode:  preflight.Serving.Prepared.DataInode,
			}},
	}
	type result struct {
		receipt executionplan.PostgresRollbackServingReceipt
		err     error
	}
	results := make(chan result, 1)
	go func() {
		receipt, err := exchange.ReportPostgresRollbackOriginalServing(ctx, attempt, report)
		results <- result{receipt: receipt, err: err}
	}()
	var request *agentpb.BackingChangePostgresRollbackServingReport
	select {
	case outgoing := <-exchange.outgoing:
		request = outgoing.GetBackingChangePostgresRollbackServingReport()
	case <-ctx.Done():
		t.Fatal("serving report did not reach the Agent stream")
	}
	expected := executionplan.PostgresRollbackServingReceipt{
		Revision: 43, RecordedAt: report.ObservedAt.Add(time.Millisecond),
		EndpointProof: workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)},
		ServingProof:  workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)},
	}
	ack, err := executionplan.EncodePostgresRollbackServingAck(request, expected)
	if err != nil {
		t.Fatal(err)
	}
	send := func(ack *agentpb.BackingChangePostgresRollbackServingAck, want bool) {
		t.Helper()
		handled, err := exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRollbackServingAck{
				BackingChangePostgresRollbackServingAck: ack,
			}},
		)
		if !handled || (err == nil) != want {
			t.Fatalf("unexpected serving ACK routing: handled=%t, err=%v", handled, err)
		}
	}
	changed := proto.CloneOf(ack)
	changed.Accepted.Original.EndpointId = strings.Repeat("e", 64)
	send(changed, false)
	changed = proto.CloneOf(ack)
	changed.ServingProof = proto.CloneOf(changed.EndpointProof)
	send(changed, false)
	send(ack, true)
	got := <-results
	if got.err != nil || got.receipt != expected {
		t.Fatalf("serving ACK did not resolve both exact proofs: %+v", got)
	}
}
