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

func TestNativePostgresRollbackEnableAndStartedBindExactTransport(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	rollback, progress, preflight := nativeRollbackTransportFixture(t, assigned)
	attempt.Input, attempt.StartedAt = progress.Plan, &assigned
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	request := func() *agentpb.AgentMessage {
		t.Helper()
		select {
		case outgoing := <-exchange.outgoing:
			return outgoing
		case <-ctx.Done():
			t.Fatal("rollback stage did not reach the Agent stream")
			return nil
		}
	}
	accept := func(response *agentpb.ControllerMessage, want bool) {
		t.Helper()
		ok, err := exchange.accept(response)
		if !ok || (err == nil) != want {
			t.Fatalf("unexpected rollback response routing: handled=%t, err=%v", ok, err)
		}
	}
	proof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)}
	for range 2 {
		progress, err = progress.Begin(rollback)
		if err != nil {
			t.Fatal(err)
		}
		progress, err = progress.Acknowledge(rollback, backingchange.RollbackReceipt{
			Effect: *progress.Pending, Observed: progress.Pending.Target, Proof: proof,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	progress, err = progress.Begin(rollback)
	if err != nil {
		t.Fatal(err)
	}
	const verifyRevision, grantRevision = 111, 112
	at := assigned.Add(10 * time.Millisecond)
	observed := executionplan.PostgresRollbackOriginalReport{
		FenceRevision: 110, Original: preflight.Original, ObservedAt: at,
		Candidate: executionplan.PostgresRollbackFencedRuntime{ContainerID: preflight.Serving.Prepared.ContainerID,
			StartedAt: preflight.Serving.StartedAt, FinishedAt: preflight.ObservedAt,
			Storage: backingchange.PostgresStorageIdentity{
				Device: preflight.Serving.Prepared.DataDevice,
				Inode:  preflight.Serving.Prepared.DataInode,
			}},
		OriginalImageID: "sha256:" + strings.Repeat("f", 64), OriginalArtifactSHA256: strings.Repeat("e", 64),
	}
	type result struct {
		grant composehelper.PostgresRollbackEnableGrant
		err   error
	}
	grantResults := make(chan result, 1)
	go func() {
		grant, err := exchange.RequestPostgresRollbackEnableOriginal(ctx, attempt, *progress.Pending,
			executionplan.PostgresRollbackEnableRequest{VerifyRevision: verifyRevision, Observation: observed})
		grantResults <- result{grant, err}
	}()
	sent := request().GetBackingChangePostgresRollbackEnableRequest()
	admittedAt := at.Add(time.Millisecond)
	ack, err := executionplan.EncodePostgresRollbackEnableGrant(
		sent,
		*progress.Pending,
		grantRevision,
		admittedAt,
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	wrong := proto.CloneOf(ack)
	wrong.Accepted.Observed.Original.DataInode++
	sendGrant := func(grant *agentpb.BackingChangePostgresRollbackEnableGrant, want bool) {
		accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRollbackEnableGrant{
			BackingChangePostgresRollbackEnableGrant: grant}}, want)
	}
	sendGrant(wrong, false)
	wrong = proto.CloneOf(ack)
	wrong.Effect = []byte("{}")
	sendGrant(wrong, false)
	sendGrant(ack, true)
	got := <-grantResults
	if got.err != nil || !got.grant.Replay || got.grant.Revision != grantRevision ||
		got.grant.AdmittedAt != admittedAt || got.grant.Effect != *progress.Pending {
		t.Fatalf("grant lost native replay, authority or recorded time: %+v", got)
	}
	testNativePostgresRollbackStartedAck(t, ctx, exchange, attempt, observed, grantRevision, proof, request, accept)
}

func testNativePostgresRollbackStartedAck(
	t *testing.T,
	ctx context.Context,
	exchange *nativeExchange,
	attempt workexecution.Attempt,
	observed executionplan.PostgresRollbackOriginalReport,
	grantRevision int64,
	proof workexecution.Input,
	request func() *agentpb.AgentMessage,
	accept func(*agentpb.ControllerMessage, bool),
) {
	t.Helper()
	type receiptResult struct {
		proof    workexecution.Input
		revision int64
		err      error
	}
	report := executionplan.PostgresRollbackStartedReport{
		GrantRevision: grantRevision, Candidate: observed.Candidate, ObservedAt: observed.ObservedAt.Add(3 * time.Millisecond),
		Original: executionplan.PostgresRollbackStartedRuntime{ContainerID: observed.Original.ContainerID,
			LocalImageID: observed.OriginalImageID, ArtifactSHA256: observed.OriginalArtifactSHA256, Storage: observed.Original.Storage,
			NetworkID: strings.Repeat("9", 64), EndpointID: strings.Repeat("a", 64), Address: "10.34.0.5",
			StartedAt: observed.ObservedAt.Add(2 * time.Millisecond)},
	}
	result := make(chan receiptResult, 1)
	go func() {
		proof, revision, err := exchange.ReportPostgresRollbackOriginalStarted(ctx, attempt, report)
		result <- receiptResult{proof, revision, err}
	}()
	ack, err := executionplan.EncodePostgresRollbackStartedAck(
		request().GetBackingChangePostgresRollbackStartedReport(),
		grantRevision+1,
		proof,
	)
	if err != nil {
		t.Fatal(err)
	}
	send := func(ack *agentpb.BackingChangePostgresRollbackStartedAck, want bool) {
		accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRollbackStartedAck{
			BackingChangePostgresRollbackStartedAck: ack}}, want)
	}
	wrong := proto.CloneOf(ack)
	wrong.Accepted.Original.EndpointId = strings.Repeat("b", 64)
	send(wrong, false)
	send(ack, true)
	got := <-result
	if got.err != nil || got.revision != grantRevision+1 || got.proof != proof {
		t.Fatalf("receipt did not acknowledge the exact started observation: %+v", got)
	}
}

func TestNativePostgresRollbackPendingEnableUsesSavedObservation(t *testing.T) {
	now := time.Now().UTC()
	verified := executionplan.PostgresRollbackOriginalReport{FenceRevision: 10, ObservedAt: now.Add(-time.Second),
		Original: executionplan.PostgresRollbackFencedRuntime{
			Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
		}}
	saved := verified
	saved.ObservedAt = now.Add(-time.Millisecond)
	stages := executionplan.PostgresRollbackAssignmentStages{
		VerifyRevision: 11, EnableRevision: 12, VerifiedOriginal: &verified, EnableRecordedAt: now,
		EnableOriginal: &executionplan.PostgresRollbackAssignmentEnableOriginal{VerifyRevision: 11, Observation: saved},
	}
	got, err := postgresRollbackResumeEnableObservation(stages, 11, verified)
	if err != nil || got != saved || got.ObservedAt == verified.ObservedAt {
		t.Fatalf("resume did not preserve the exact committed observation: %+v, %v", got, err)
	}
	stages.EnableOriginal.Observation.Original.Storage.Inode++
	if _, err := postgresRollbackResumeEnableObservation(stages, 11, verified); err == nil {
		t.Fatal("resume accepted an unrelated original inode")
	}
}
