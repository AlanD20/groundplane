package agent

import (
	"context"
	"crypto/sha256"
	"errors"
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

func TestNativeBackingChangePostgresDormantSeparatesVerification(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	effect := backingchange.Effect{
		Plan: attempt.Input, Sequence: 1, Step: backingchange.VerifyCandidate,
		CandidateInput: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)},
		Target:         backingchange.RuntimeGeneration{VolumeID: ids.New(ids.KindVolume)},
	}
	observation := executionplan.EncodeDormantBackingCandidate(executionplan.DormantBackingCandidate{
		Input: effect.CandidateInput, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("a", 64),
		LocalImageID: "sha256:" + strings.Repeat("b", 64), ConfigSHA256: sha256.Sum256([]byte("resolved config")),
		DataVolumeID: effect.Target.VolumeID, DataDockerName: "gp_vol_" + strings.ToLower(effect.Target.VolumeID),
		DataDevice: 1, DataInode: 2,
	})
	const grantRevision = 18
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
	foreign := proto.CloneOf(observation)
	foreign.CandidateInputId = ids.New(ids.KindPlan)
	if err := exchange.RecordBackingChangePostgresDormant(ctx, attempt, effect, grantRevision, foreign); err == nil ||
		ctx.Err() != nil {
		t.Fatal("accepted foreign candidate input")
	}
	recordCtx, stopRecord := context.WithCancel(ctx)
	defer stopRecord()
	result := make(chan error, 1)
	go func() {
		result <- exchange.RecordBackingChangePostgresDormant(recordCtx, attempt, effect, grantRevision, observation)
	}()
	record := request().GetBackingChangePostgresDormantRequest()
	if !proto.Equal(record.GetRecord(), observation) || !record.GetScope().GetLookup() ||
		!proto.Equal(
			record.GetScope().GetAttempt(),
			start.GetAttempt(),
		) || record.GetScope().GetGrantRevision() != grantRevision {
		t.Fatalf("record mode or exact pending grant changed: %v", record)
	}
	stopRecord()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("lost ACK returned %v", err)
		}
	case <-ctx.Done():
		t.Fatal("record did not return after cancellation")
	}
	dormant := &agentpb.BackingChangePostgresDormantAck{
		Attempt: start.GetAttempt(), GrantRevision: grantRevision, Observation: observation, DormantRevision: grantRevision + 1,
	}
	sendDormant := func(ack *agentpb.BackingChangePostgresDormantAck) (bool, error) {
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresDormantAck{
				BackingChangePostgresDormantAck: ack,
			}},
		)
	}

	go func() {
		got, err := exchange.LookupBackingChangePostgresDormant(ctx, attempt, effect, grantRevision)
		if err == nil && !proto.Equal(got, observation) {
			err = invalidBackingChangePostgresDormant()
		}
		result <- err
	}()
	if lookup := request().GetBackingChangePostgresDormantRequest(); !lookup.GetLookup() {
		t.Fatalf("could not issue independent lookup after lost record ACK: %v", lookup)
	}
	if handled, err := sendDormant(dormant); !handled || err != nil {
		t.Fatalf("late record ACK did not retire abandoned record without affecting lookup: %t, %v", handled, err)
	}
	lookupAck := proto.CloneOf(dormant)
	lookupAck.Lookup = true
	if handled, err := sendDormant(lookupAck); !handled || err != nil {
		t.Fatalf("exact lookup ACK failed: %t, %v", handled, err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("lookup did not return committed dormant proof")
	}

	type verification struct {
		revision int64
		err      error
	}
	verified := make(chan verification, 1)
	go func() {
		revision, err := exchange.VerifyBackingChangePostgresCandidate(ctx, attempt, effect, grantRevision, observation)
		verified <- verification{revision, err}
	}()
	if verify := request().GetBackingChangePostgresVerifyRequest(); !proto.Equal(verify.GetExpected(), observation) {
		t.Fatalf("verify did not send exact dormant generation: %v", verify)
	}
	if handled, err := sendDormant(dormant); !handled || err == nil {
		t.Fatalf("dormant record ACK satisfied independent verify waiter: %t, %v", handled, err)
	}
	verify := &agentpb.BackingChangePostgresVerifyAck{
		Attempt: start.GetAttempt(), GrantRevision: grantRevision, Observation: observation, ReceiptRevision: grantRevision + 2,
	}
	sendVerify := func(ack *agentpb.BackingChangePostgresVerifyAck) (bool, error) {
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresVerifyAck{
				BackingChangePostgresVerifyAck: ack,
			}},
		)
	}
	wrong := proto.CloneOf(verify)
	wrong.Observation.DataInode++
	if handled, err := sendVerify(wrong); !handled || err == nil {
		t.Fatalf("foreign verification proof matched local expectation: %t, %v", handled, err)
	}
	if handled, err := sendVerify(verify); !handled || err != nil {
		t.Fatalf("exact verified proof was refused: %t, %v", handled, err)
	}
	select {
	case got := <-verified:
		if got.err != nil || got.revision != verify.GetReceiptRevision() {
			t.Fatalf("lost exact committed receipt: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("verification did not return committed revision")
	}

	const placementRevision = grantRevision + 3
	go func() {
		revision, err := exchange.verifyBackingChangePostgresCandidate(
			ctx,
			attempt,
			effect,
			grantRevision,
			placementRevision,
			observation,
		)
		verified <- verification{revision, err}
	}()
	if managed := request().GetBackingChangePostgresVerifyRequest(); managed.GetManagedPlacementRevision() != placementRevision ||
		!proto.Equal(managed.GetExpected(), observation) {
		t.Fatal("Managed verification lost its exact placement or dormant proof")
	}
	if handled, err := sendVerify(verify); !handled || err == nil {
		t.Fatalf("Direct receipt satisfied the Managed waiter: %t, %v", handled, err)
	}
	managed := proto.CloneOf(verify)
	managed.ManagedPlacementRevision, managed.ReceiptRevision = placementRevision, placementRevision+2
	wrongPlacement := proto.CloneOf(managed)
	wrongPlacement.ManagedPlacementRevision++
	if handled, err := sendVerify(wrongPlacement); !handled || err == nil {
		t.Fatalf("foreign placement satisfied the Managed waiter: %t, %v", handled, err)
	}
	premature := proto.CloneOf(managed)
	premature.ReceiptRevision = placementRevision
	if handled, err := sendVerify(premature); !handled || err == nil {
		t.Fatalf("receipt did not follow its placement: %t, %v", handled, err)
	}
	if handled, err := sendVerify(managed); !handled || err != nil {
		t.Fatalf("exact Managed verification refused: %t, %v", handled, err)
	}
	select {
	case got := <-verified:
		if got.err != nil || got.revision != managed.GetReceiptRevision() {
			t.Fatalf("lost exact Managed receipt: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("Managed verification did not return committed revision")
	}
}
