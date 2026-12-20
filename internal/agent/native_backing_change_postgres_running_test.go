package agent

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeBackingChangePostgresRunningSeparatesEnableAndEndpoint(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	volume := ids.New(ids.KindVolume)
	prepared := executionplan.DormantBackingCandidate{
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)},
		ArtifactID: ids.New(
			ids.KindConfig,
		), ContainerID: strings.Repeat("a", 64), LocalImageID: "sha256:" + strings.Repeat("b", 64),
		ConfigSHA256: sha256.Sum256([]byte("resolved config")), DataVolumeID: volume,
		DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2,
	}
	generation, err := prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	started := executionplan.StartedBackingPostgresCandidate{
		Prepared:   prepared,
		StartedAt:  assigned.Add(time.Millisecond),
		Network:    network,
		NetworkID:  strings.Repeat("c", 64),
		EndpointID: strings.Repeat("e", 64),
		Address:    "10.35.0.2",
	}
	proof := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("f", 64)}
	enable := backingchange.Effect{
		Plan:     attempt.Input,
		Sequence: 4,
		Step:     backingchange.EnableCandidate,
		Target:   generation,
		After:    proof,
	}
	endpoint := enable
	endpoint.Sequence, endpoint.Step = 5, backingchange.SwitchEndpoint
	const enableGrant, dispatchRevision, endpointGrant = 18, 19, 21
	observedAt := time.Now().UTC()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := encodeNativePostgresRunningReport(ctx, attempt, enable, enableGrant, 0, started, observedAt); err == nil {
		t.Fatal("enable report accepted a missing dispatch revision")
	}
	if _, err := encodeNativePostgresRunningReport(ctx, attempt, endpoint, endpointGrant, dispatchRevision, started, observedAt); err == nil {
		t.Fatal("Direct endpoint observation accepted dispatch authority")
	}
	if _, err := encodeNativePostgresRunningReport(ctx, attempt, enable, enableGrant, dispatchRevision, started, assigned); err == nil {
		t.Fatal("report accepted observation time before candidate start")
	}
	foreign := started
	foreign.Prepared.DataInode++
	if _, err := encodeNativePostgresRunningReport(ctx, attempt, endpoint, endpointGrant, 0, foreign, observedAt); err == nil {
		t.Fatal("observed generation differs from granted candidate")
	}
	type result struct {
		proof    workexecution.Input
		revision int64
		err      error
	}
	send := func(ack *agentpb.BackingChangePostgresRunningAck) (bool, error) {
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRunningAck{
				BackingChangePostgresRunningAck: ack,
			}},
		)
	}
	var prior *agentpb.BackingChangePostgresRunningAck
	for _, test := range []struct {
		effect   backingchange.Effect
		grant    int64
		dispatch int64
		step     agentpb.BackingChangePostgresRunningStep
	}{
		{enable, enableGrant, dispatchRevision, agentpb.BackingChangePostgresRunningStep_BACKING_CHANGE_POSTGRES_RUNNING_STEP_ENABLED},
		{endpoint, endpointGrant, 0, agentpb.BackingChangePostgresRunningStep_BACKING_CHANGE_POSTGRES_RUNNING_STEP_DIRECT_ENDPOINT},
	} {
		returned := make(chan result, 1)
		go func() {
			proof, revision, err := exchange.ReportBackingChangePostgresRunning(
				ctx,
				attempt,
				test.effect,
				test.grant,
				test.dispatch,
				started,
				observedAt,
			)
			returned <- result{proof, revision, err}
		}()
		var report *agentpb.BackingChangePostgresRunningReport
		select {
		case outgoing := <-exchange.outgoing:
			report = outgoing.GetBackingChangePostgresRunningReport()
		case <-ctx.Done():
			t.Fatal("running report did not reach native stream")
		}
		if !proto.Equal(report.GetAttempt(), start.GetAttempt()) || report.GetStep() != test.step ||
			report.GetGrantRevision() != test.grant ||
			report.GetDispatchRevision() != test.dispatch ||
			!proto.Equal(report.GetStarted(), executionplan.EncodeStartedBackingPostgresCandidate(started)) {
			t.Fatalf("outbound running report changed granted observation: %v", report)
		}
		if prior != nil {
			if handled, err := send(prior); !handled || err == nil {
				t.Fatalf("stale enable receipt satisfied Direct endpoint observation: %t, %v", handled, err)
			}
		}
		ack := &agentpb.BackingChangePostgresRunningAck{
			Accepted:        report,
			ReceiptRevision: test.grant + 2,
			ProofId:         proof.ID,
			ProofSha256:     proof.SHA256,
		}
		wrong := proto.CloneOf(ack)
		wrong.Accepted.Started.EndpointId = strings.Repeat("9", 64)
		if handled, err := send(wrong); !handled || err == nil {
			t.Fatalf("substituted endpoint evidence satisfied pending report: %t, %v", handled, err)
		}
		if handled, err := send(ack); !handled || err != nil {
			t.Fatalf("exact committed receipt refused: %t, %v", handled, err)
		}
		select {
		case got := <-returned:
			if got.err != nil || got.revision != ack.GetReceiptRevision() || got.proof != proof {
				t.Fatalf("lost committed running observation receipt: %+v", got)
			}
		case <-ctx.Done():
			t.Fatal("running exchange did not return committed receipt")
		}
		prior = ack
	}
}
