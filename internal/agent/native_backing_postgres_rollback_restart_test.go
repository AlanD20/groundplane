package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativePostgresRollbackRestartBindsAdmissionAndReadback(t *testing.T) {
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
	action := executionplan.PostgresRollbackRestartAction{
		ServingRevision: 42, Policy: backingchange.RestartPolicy{Name: "on-failure", MaximumRetryCount: 3},
		Original: executionplan.PostgresRollbackStartedRuntime{ContainerID: preflight.Original.ContainerID,
			LocalImageID: "sha256:" + strings.Repeat("f", 64), ArtifactSHA256: strings.Repeat("e", 64),
			NetworkID: preflight.Serving.NetworkID, EndpointID: strings.Repeat("b", 64), Address: "10.34.0.5",
			StartedAt: assigned.Add(10 * time.Millisecond), Storage: preflight.Original.Storage},
		Candidate: executionplan.PostgresRollbackFencedRuntime{ContainerID: preflight.Serving.Prepared.ContainerID,
			StartedAt: preflight.Serving.StartedAt, FinishedAt: preflight.ObservedAt,
			Storage: backingchange.PostgresStorageIdentity{
				Device: preflight.Serving.Prepared.DataDevice,
				Inode:  preflight.Serving.Prepared.DataInode,
			}},
	}
	admittedAt := assigned.Add(40 * time.Millisecond)
	type actionResult struct {
		grant composehelper.PostgresRollbackRestartGrant
		err   error
	}
	results := make(chan actionResult, 1)
	go func() {
		grant, err := exchange.requestPostgresRollbackRestart(ctx, attempt, action)
		results <- actionResult{grant, err}
	}()
	request := expectRollbackWorkerRequest(t, ctx, exchange).GetBackingChangePostgresRollbackRestartRequest()
	grant, err := executionplan.EncodePostgresRollbackRestartGrant(request, 43, admittedAt, true)
	if err != nil {
		t.Fatal(err)
	}
	asGrant := func(grant *agentpb.BackingChangePostgresRollbackRestartGrant) *agentpb.ControllerMessage {
		return &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRollbackRestartGrant{
			BackingChangePostgresRollbackRestartGrant: grant}}
	}
	changed := proto.CloneOf(grant)
	changed.Admitted.MaximumRetryCount++
	if handled, err := exchange.accept(asGrant(changed)); !handled || err == nil {
		t.Fatal("restart grant authorized a different retry policy")
	}
	acceptRollbackWorkerResponse(t, exchange, asGrant(grant))
	got := <-results
	if got.err != nil || got.grant.Revision != 43 || !got.grant.Replay ||
		got.grant.ApprovedPolicy != action.Policy || !got.grant.AdmittedAt.Equal(admittedAt) {
		t.Fatalf("restart grant lost exact replay authority: %+v", got)
	}
	testNativePostgresRollbackRestartReadback(t, ctx, exchange, attempt, action, got.grant)
}

func testNativePostgresRollbackRestartReadback(
	t *testing.T,
	ctx context.Context,
	exchange *nativeExchange,
	attempt workexecution.Attempt,
	action executionplan.PostgresRollbackRestartAction,
	grant composehelper.PostgresRollbackRestartGrant,
) {
	t.Helper()
	readback := composehelper.PostgresRollbackRestartReadback{GrantRevision: grant.Revision,
		PostgresRollbackRestartObservation: composehelper.PostgresRollbackRestartObservation{
			Original: action.Original, Candidate: action.Candidate, Policy: action.Policy, ObservedAt: time.Now().UTC(),
		}}
	wrong := readback
	wrong.Candidate.Storage.Inode++
	if _, err := exchange.reportPostgresRollbackRestart(ctx, attempt, action, wrong); err == nil {
		t.Fatal("restart policy accepted a different fenced candidate")
	}
	type receiptResult struct {
		revision int64
		err      error
	}
	results := make(chan receiptResult, 1)
	go func() {
		revision, err := exchange.reportPostgresRollbackRestart(ctx, attempt, action, readback)
		results <- receiptResult{revision, err}
	}()
	report := expectRollbackWorkerRequest(t, ctx, exchange).GetBackingChangePostgresRollbackRestartReport()
	ack, err := executionplan.EncodePostgresRollbackRestartAck(report, 44)
	if err != nil {
		t.Fatal(err)
	}
	asAck := func(ack *agentpb.BackingChangePostgresRollbackRestartAck) *agentpb.ControllerMessage {
		return &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRollbackRestartAck{
			BackingChangePostgresRollbackRestartAck: ack}}
	}
	changed := proto.CloneOf(ack)
	changed.Accepted.ObservedAtUnixNano--
	if handled, err := exchange.accept(asAck(changed)); !handled || err == nil {
		t.Fatal("restart receipt accepted a different observation")
	}
	acceptRollbackWorkerResponse(t, exchange, asAck(ack))
	got := <-results
	if got.err != nil || got.revision != 44 {
		t.Fatalf("restart proof did not record its receipt: %+v", got)
	}
}
