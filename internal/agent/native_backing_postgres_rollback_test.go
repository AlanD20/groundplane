package agent

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativePostgresRollbackCheckpointsBindExactAttemptsEffectsAndObservations(t *testing.T) {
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
			t.Fatal("rollback checkpoint did not reach the Agent stream")
			return nil
		}
	}
	accept := func(message *agentpb.ControllerMessage, want bool) {
		t.Helper()
		handled, err := exchange.accept(message)
		if !handled || (err == nil) != want {
			t.Fatalf("unexpected rollback response routing outcome: handled=%t, err=%v", handled, err)
		}
	}
	const fenceGrantRevision = 101
	type grantOutcome struct {
		grant backupruntime.PostgresRollbackFenceGrant
		err   error
	}
	granted := make(chan grantOutcome, 1)
	go func() {
		grant, err := exchange.RequestPostgresRollbackFenceGrant(ctx, attempt, rollback, progress, preflight)
		granted <- grantOutcome{grant, err}
	}()
	sentPreflight := request().GetBackingChangePostgresRollbackFencePreflight()
	expected, err := progress.Begin(rollback)
	if err != nil {
		t.Fatal(err)
	}
	grantAck, err := executionplan.EncodePostgresRollbackFenceGrant(
		sentPreflight,
		*expected.Pending,
		fenceGrantRevision,
		false,
	)
	if err != nil {
		t.Fatal(err)
	}
	badGrant := proto.CloneOf(grantAck)
	badGrant.Effect = []byte("{}")
	sendGrant := func(ack *agentpb.BackingChangePostgresRollbackFenceGrant, want bool) {
		accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRollbackFenceGrant{
			BackingChangePostgresRollbackFenceGrant: ack}}, want)
	}
	sendGrant(badGrant, false)
	badGrant = proto.CloneOf(grantAck)
	badGrant.Accepted.Original.DataInode++
	sendGrant(badGrant, false)
	sendGrant(grantAck, true)
	select {
	case result := <-granted:
		if result.err != nil || result.grant.GrantRevision != fenceGrantRevision ||
			result.grant.ReplayOnly || *result.grant.Cutover.Pending != *expected.Pending {
			t.Fatalf("exact rollback fence grant not delivered: %+v", result)
		}
	case <-ctx.Done():
		t.Fatal("rollback grant did not return")
	}

	type actionOutcome struct {
		new bool
		err error
	}
	for _, replay := range []bool{false, true} {
		actionResult := make(chan actionOutcome, 1)
		go func() {
			fresh, err := exchange.AdmitPostgresRollbackFenceAction(
				ctx,
				backupruntime.PostgresRollbackFenceMutation{Attempt: attempt,
					Effect: *expected.Pending, GrantRevision: fenceGrantRevision, Action: backingfence.RequestShutdown, Candidate: preflight.Serving},
			)
			actionResult <- actionOutcome{fresh, err}
		}()
		sent := request().GetBackingChangePostgresRollbackFenceActionRequest()
		ack, err := executionplan.EncodePostgresRollbackFenceActionAck(sent, fenceGrantRevision+1, replay)
		if err != nil {
			t.Fatal(err)
		}
		sendAction := func(ack *agentpb.BackingChangePostgresRollbackFenceActionAck, want bool) {
			accept(
				&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangePostgresRollbackFenceActionAck{
						BackingChangePostgresRollbackFenceActionAck: ack},
				},
				want,
			)
		}
		wrong := proto.CloneOf(ack)
		wrong.Admitted.Candidate.EndpointId = strings.Repeat("b", 64)
		sendAction(wrong, false)
		sendAction(ack, true)
		select {
		case result := <-actionResult:
			if result.err != nil || result.new == replay {
				t.Fatalf("action acknowledgement did not preserve fresh versus replay semantics: %+v", result)
			}
		case <-ctx.Done():
			t.Fatal("rollback action did not return")
		}
	}

	denied := make(chan error, 1)
	go func() {
		fresh, err := exchange.AdmitPostgresRollbackFenceAction(
			ctx,
			backupruntime.PostgresRollbackFenceMutation{Attempt: attempt,
				Effect: *expected.Pending, GrantRevision: fenceGrantRevision, Action: backingfence.RequestShutdown, Candidate: preflight.Serving},
		)
		if fresh {
			denied <- nil
			return
		}
		denied <- err
	}()
	refusal, err := workreceipt.Reject(request(), "state.conflict", "candidate fence grant changed")
	if err != nil {
		t.Fatal(err)
	}
	badRefusal := proto.CloneOf(refusal)
	badRefusal.GetWorkReportRejection().ReportSha256[0] ^= 0xff
	accept(badRefusal, false)
	accept(refusal, true)
	select {
	case err := <-denied:
		if err == nil {
			t.Fatal("a refused rollback action authorized a write")
		}
	case <-ctx.Done():
		t.Fatal("exact refusal did not wake the pending action")
	}

	exerciseNativeRollbackReports(t, ctx, exchange, attempt, preflight, fenceGrantRevision, request, accept)
}

func exerciseNativeRollbackReports(
	t *testing.T,
	ctx context.Context,
	exchange *nativeExchange,
	attempt workexecution.Attempt,
	preflight executionplan.PostgresRollbackPreflight,
	revision int64,
	request func() *agentpb.AgentMessage,
	accept func(*agentpb.ControllerMessage, bool),
) {
	t.Helper()
	fenced := func(id string, started, finished time.Time) backingfence.Observation {
		return backingfence.Observation{
			ContainerID:     id,
			Status:          backingfence.Exited,
			RestartDisabled: true,
			StartedAt:       started,
			FinishedAt:      finished,
		}
	}
	candidate := preflight.Serving
	observation := backupruntime.PostgresRollbackFenceObservation{GrantRevision: revision, ObservedAt: time.Now().UTC(),
		Original: fenced(
			preflight.Original.ContainerID,
			preflight.Original.StartedAt,
			preflight.Original.FinishedAt,
		),
		Candidate:    fenced(candidate.Prepared.ContainerID, candidate.StartedAt, preflight.ObservedAt),
		OriginalData: preflight.Original.Storage,
		CandidateData: backingchange.PostgresStorageIdentity{
			Device: candidate.Prepared.DataDevice,
			Inode:  candidate.Prepared.DataInode,
		},
	}
	type receiptOutcome struct {
		proof    workexecution.Input
		revision int64
		recorded time.Time
		err      error
	}
	proof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)}
	receipts := make(chan receiptOutcome, 1)
	checkReceipt := func(wantRevision int64, wantRecorded time.Time) {
		t.Helper()
		select {
		case got := <-receipts:
			if got.err != nil || got.revision != wantRevision || got.proof != proof ||
				!got.recorded.Equal(wantRecorded) {
				t.Fatalf("rollback receipt lost exact proof or revision: %+v", got)
			}
		case <-ctx.Done():
			t.Fatal("rollback receipt did not return")
		}
	}
	go func() {
		proof, revision, recorded, err := exchange.ReportPostgresRollbackFence(ctx, attempt, observation)
		receipts <- receiptOutcome{proof: proof, revision: revision, recorded: recorded, err: err}
	}()
	sentFence := request().GetBackingChangePostgresRollbackFenceReport()
	fenceReceiptRevision := revision + 3
	recorded := time.Now().UTC()
	fence, err := executionplan.EncodePostgresRollbackFenceReceiptAck(sentFence, fenceReceiptRevision, proof, recorded)
	if err != nil {
		t.Fatal(err)
	}
	sendFence := func(ack *agentpb.BackingChangePostgresRollbackFenceReceiptAck, want bool) {
		accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRollbackFenceReceiptAck{
				BackingChangePostgresRollbackFenceReceiptAck: ack}},
			want,
		)
	}
	wrong := proto.CloneOf(fence)
	wrong.Accepted.Candidate.FinishedAtUnixNano++
	sendFence(wrong, false)
	wrong = proto.CloneOf(fence)
	wrong.RecordedAtUnixNano = sentFence.GetObservedAtUnixNano() - 1
	sendFence(wrong, false)
	sendFence(fence, true)
	checkReceipt(fenceReceiptRevision, recorded)

	go func() {
		proof, revision, err := exchange.ReportPostgresRollbackOriginal(
			ctx,
			attempt,
			executionplan.PostgresRollbackOriginalReport{
				FenceRevision: fenceReceiptRevision, Original: preflight.Original, ObservedAt: time.Now().UTC(),
				Candidate: executionplan.PostgresRollbackFencedRuntime{ContainerID: observation.Candidate.ContainerID,
					StartedAt: observation.Candidate.StartedAt, FinishedAt: observation.Candidate.FinishedAt, Storage: observation.CandidateData},
				OriginalImageID: "sha256:" + strings.Repeat("e", 64), OriginalArtifactSHA256: strings.Repeat("a", 64),
			},
		)
		receipts <- receiptOutcome{proof: proof, revision: revision, err: err}
	}()
	sentOriginal := request().GetBackingChangePostgresRollbackOriginalReport()
	original, err := executionplan.EncodePostgresRollbackOriginalAck(sentOriginal, fenceReceiptRevision+1, proof)
	if err != nil {
		t.Fatal(err)
	}
	sendOriginal := func(ack *agentpb.BackingChangePostgresRollbackOriginalAck, want bool) {
		accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRollbackOriginalAck{
			BackingChangePostgresRollbackOriginalAck: ack}}, want)
	}
	wrongOriginal := proto.CloneOf(original)
	wrongOriginal.Accepted.OriginalArtifactSha256 = strings.Repeat("f", 64)
	sendOriginal(wrongOriginal, false)
	sendOriginal(original, true)
	checkReceipt(fenceReceiptRevision+1, time.Time{})
}

func nativeRollbackTransportFixture(
	t *testing.T,
	assigned time.Time,
) (backingchange.RollbackPlan, backingchange.RollbackCutover, executionplan.PostgresRollbackPreflight) {
	t.Helper()
	input := func() workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)}
	}
	previous, artifact := input(), input()
	forward := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Operation: backingchange.RestoreInstance, Mode: backingchange.Direct, Maintenance: true,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		), RestoreArtifact: &artifact, Consumers: input(), CandidateInput: input(),
		PriorRuntime: &previous, PriorVolume: ids.New(ids.KindVolume), CandidateVolume: ids.New(ids.KindVolume),
	}
	ref, err := forward.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := forward.NewCutover(ref)
	if err != nil {
		t.Fatal(err)
	}
	prepared := executionplan.DormantBackingCandidate{
		Input:          forward.CandidateInput,
		ArtifactID:     ids.New(ids.KindConfig),
		ContainerID:    strings.Repeat("a", 64),
		LocalImageID:   "sha256:" + strings.Repeat("b", 64),
		ConfigSHA256:   sha256.Sum256([]byte("exact rollback candidate")),
		DataVolumeID:   forward.CandidateVolume,
		DataDockerName: "gp_vol_" + strings.ToLower(forward.CandidateVolume),
		DataDevice:     1,
		DataInode:      2,
	}
	generation, err := prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	for range 6 {
		cutover, err = cutover.Begin(forward)
		if err != nil {
			t.Fatal(err)
		}
		receipt := backingchange.Receipt{Effect: *cutover.Pending, Observed: cutover.Pending.Target, Proof: input()}
		if cutover.Pending.Step == backingchange.VerifyCandidate {
			receipt.Observed, receipt.Proof = generation, generation.Runtime
		}
		cutover, err = cutover.Acknowledge(forward, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	rollback, err := backingchange.PlanRollback(
		forward,
		cutover,
		backingchange.RollbackRequest{ID: ids.New(ids.KindPlan),
			Retained: backingchange.RuntimeGeneration{
				Runtime:  previous,
				VolumeID: forward.PriorVolume,
			}, DiscardCandidateWrites: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	rollbackRef, err := rollback.Reference()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := rollback.NewCutover(rollbackRef)
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	return rollback, progress, executionplan.PostgresRollbackPreflight{ObservedAt: assigned.Add(time.Millisecond),
		Original: executionplan.PostgresRollbackFencedRuntime{
			ContainerID: strings.Repeat("7", 64),
			StartedAt:   assigned.Add(-3 * time.Minute),
			FinishedAt: assigned.Add(
				-2 * time.Minute,
			),
			Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 1},
		},
		Serving: executionplan.StartedBackingPostgresCandidate{
			Prepared:   prepared,
			StartedAt:  assigned.Add(-time.Minute),
			Network:    network,
			NetworkID:  strings.Repeat("9", 64),
			EndpointID: strings.Repeat("f", 64),
			Address:    "10.34.0.2",
		}}
}
