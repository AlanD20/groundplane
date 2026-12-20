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
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeBackingChangePostgresEnableBindsFinalDataAndStart(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	sampleInput := func(digit string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(digit, 64)}
	}
	artifact, absence := sampleInput("a"), sampleInput("b")
	plan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(
			ids.KindEnvironment,
		), Service: ids.New(ids.KindService), Mode: backingchange.Direct, Maintenance: true,
		Operation: backingchange.RestoreInstance, RecoveryPoint: ids.New(ids.KindRecoveryPoint), RestoreArtifact: &artifact, PriorAbsence: &absence,
		CandidateInput: sampleInput("c"), CandidateVolume: ids.New(ids.KindVolume), Consumers: sampleInput("d")}
	attempt.Input, err = plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	candidate := executionplan.DormantBackingCandidate{
		Input: plan.CandidateInput, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("a", 64),
		LocalImageID: "sha256:" + strings.Repeat("b", 64), ConfigSHA256: sha256.Sum256([]byte("resolved config")),
		DataVolumeID: plan.CandidateVolume, DataDockerName: "gp_vol_" + strings.ToLower(plan.CandidateVolume), DataDevice: 1, DataInode: 2,
	}
	generation, err := candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := plan.NewCutover(attempt.Input)
	if err != nil {
		t.Fatal(err)
	}
	begin := func(current backingchange.Cutover) backingchange.Cutover {
		t.Helper()
		next, err := current.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		return next
	}
	acknowledge := func(current backingchange.Cutover, receipt backingchange.Receipt) backingchange.Cutover {
		t.Helper()
		next, err := current.Acknowledge(plan, receipt)
		if err != nil {
			t.Fatal(err)
		}
		return next
	}
	cutover = begin(cutover)
	cutover = begin(
		acknowledge(
			cutover,
			backingchange.Receipt{Effect: *cutover.Pending, Observed: generation, Proof: sampleInput("e")},
		),
	)
	fence := backingchange.Receipt{Effect: *cutover.Pending, Proof: sampleInput("f")}
	cutover = begin(acknowledge(cutover, fence))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	request := func() *agentpb.AgentMessage {
		t.Helper()
		select {
		case outgoing := <-exchange.outgoing:
			return outgoing
		case <-ctx.Done():
			t.Fatal("request did not reach native stream")
			return nil
		}
	}
	const finalGrant, startGrant = 18, 20
	if _, _, err := exchange.ReportBackingChangePostgresFinalData(ctx, attempt, *cutover.Pending, finalGrant,
		plan, fence, candidate, attempt.Deadline); err == nil || ctx.Err() != nil {
		t.Fatal("accepted an observation outside its attempt window")
	}
	type finalResult struct {
		proof    workexecution.Input
		revision int64
		err      error
	}
	final := make(chan finalResult, 1)
	go func(effect backingchange.Effect) {
		proof, revision, err := exchange.ReportBackingChangePostgresFinalData(
			ctx,
			attempt,
			effect,
			finalGrant,
			plan,
			fence,
			candidate,
			time.Now(),
		)
		final <- finalResult{proof, revision, err}
	}(*cutover.Pending)
	finalRequest := request().GetBackingChangePostgresFinalDataRequest()
	if !proto.Equal(finalRequest.GetAttempt(), wire) || finalRequest.GetGrantRevision() != finalGrant ||
		finalRequest.GetArtifactId() != artifact.ID || finalRequest.GetArtifactSha256() != artifact.SHA256 ||
		!proto.Equal(finalRequest.GetCandidate(), executionplan.EncodeDormantBackingCandidate(candidate)) {
		t.Fatalf("outbound final-data request changed sealed proof: %v", finalRequest)
	}
	proof := sampleInput("1")
	finalAck := &agentpb.BackingChangePostgresFinalDataAck{Accepted: finalRequest, ReceiptRevision: finalGrant + 1,
		ProofId: proof.ID, ProofSha256: proof.SHA256}
	sendFinal := func(ack *agentpb.BackingChangePostgresFinalDataAck) (bool, error) {
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresFinalDataAck{
				BackingChangePostgresFinalDataAck: ack,
			}},
		)
	}
	wrongArtifact := proto.CloneOf(finalAck)
	wrongArtifact.Accepted.ArtifactId = ids.New(ids.KindPlan)
	if handled, err := sendFinal(wrongArtifact); !handled || err == nil {
		t.Fatalf("foreign selected artifact satisfied final-data waiter: %t, %v", handled, err)
	}
	if handled, err := sendFinal(finalAck); !handled || err != nil {
		t.Fatalf("exact final-data receipt was refused: %t, %v", handled, err)
	}
	select {
	case got := <-final:
		if got.err != nil || got.revision != finalAck.GetReceiptRevision() || got.proof != proof {
			t.Fatalf("lost committed final-data receipt: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("final-data exchange did not return committed receipt")
	}

	cutover = begin(
		acknowledge(cutover, backingchange.Receipt{Effect: *cutover.Pending, Observed: generation, Proof: proof}),
	)
	foreign := candidate
	foreign.DataInode++
	if _, err := exchange.AdmitBackingChangePostgresStart(ctx, attempt, *cutover.Pending, startGrant, foreign); err == nil ||
		ctx.Err() != nil {
		t.Fatal("accepted a start for unrelated candidate storage")
	}
	type startResult struct {
		admission postgresStartAdmission
		err       error
	}
	started := make(chan startResult, 1)
	go func() {
		admission, err := exchange.AdmitBackingChangePostgresStart(
			ctx,
			attempt,
			*cutover.Pending,
			startGrant,
			candidate,
		)
		started <- startResult{admission, err}
	}()
	startRequest := request().GetBackingChangePostgresStartRequest()
	if startRequest.GetGrantRevision() != startGrant ||
		!proto.Equal(startRequest.GetCandidate(), finalRequest.GetCandidate()) {
		t.Fatalf("start changed committed candidate: %v", startRequest)
	}
	if handled, err := sendFinal(finalAck); !handled || err == nil {
		t.Fatalf("late final-data receipt satisfied start waiter: %t, %v", handled, err)
	}
	admittedAt := time.Now().UTC()
	startAck := &agentpb.BackingChangePostgresStartAck{
		Admitted:           startRequest,
		DispatchRevision:   startGrant + 1,
		Replay:             true,
		AdmittedAtUnixNano: admittedAt.UnixNano(),
	}
	sendStart := func(ack *agentpb.BackingChangePostgresStartAck) (bool, error) {
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresStartAck{
				BackingChangePostgresStartAck: ack,
			}},
		)
	}
	badRevision := proto.CloneOf(startAck)
	badRevision.DispatchRevision = startGrant
	if handled, err := sendStart(badRevision); !handled || err == nil {
		t.Fatalf("uncommitted dispatch satisfied start waiter: %t, %v", handled, err)
	}
	if handled, err := sendStart(startAck); !handled || err != nil {
		t.Fatalf("exact start replay was refused: %t, %v", handled, err)
	}
	select {
	case got := <-started:
		if got.err != nil || got.admission.DispatchRevision != startAck.GetDispatchRevision() ||
			!got.admission.Replay ||
			!got.admission.AdmittedAt.Equal(admittedAt) {
			t.Fatalf("lost committed start replay: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("start exchange did not return committed dispatch revision")
	}
}
