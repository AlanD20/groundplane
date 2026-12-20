package agent

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeBackingChangePostgresRecoveryRoutesExactProof(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	effect := backingchange.Effect{Plan: attempt.Input, Sequence: 1, Step: backingchange.VerifyCandidate}
	const grantRevision = 18
	observation := executionplan.EncodePostgresRecoveryObservation(executionplan.PostgresRecoveryObservation{
		ContainerID: strings.Repeat("a", 64), StartedAt: time.Now().UTC(), ServerVersion: "16.13",
		ImageID: sha256.Sum256([]byte("image")), CatalogSHA256: sha256.Sum256([]byte("catalog")),
		PayloadDevice: 1, PayloadInode: 2, DataInode: 3,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	request := func() *agentpb.BackingChangePostgresRecoveryRequest {
		t.Helper()
		select {
		case outgoing := <-exchange.outgoing:
			return outgoing.GetBackingChangePostgresRecoveryRequest()
		case <-ctx.Done():
			t.Fatal("recovery observation request did not reach native stream")
			return nil
		}
	}
	send := func(ack *agentpb.BackingChangePostgresRecoveryAck) error {
		t.Helper()
		handled, err := exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRecoveryAck{
				BackingChangePostgresRecoveryAck: ack,
			}},
		)
		if !handled {
			t.Fatal("native stream did not recognize recovery acknowledgement")
		}
		return err
	}
	result := make(chan error, 1)
	go func() {
		result <- exchange.RecordBackingChangePostgresRecovery(ctx, attempt, effect, grantRevision, observation)
	}()
	record := request()
	if record.GetLookup() || !proto.Equal(record.GetRecord(), observation) || !record.GetScope().GetLookup() ||
		!proto.Equal(
			record.GetScope().GetAttempt(),
			start.GetAttempt(),
		) || record.GetScope().GetEffectSequence() != effect.Sequence {
		t.Fatalf("record mode or exact pending grant changed on outbound stream: %v", record)
	}
	ack := &agentpb.BackingChangePostgresRecoveryAck{
		Attempt: start.GetAttempt(), GrantRevision: grantRevision, Observation: observation, RecoveryRevision: grantRevision + 1,
	}
	differentProof := proto.CloneOf(ack)
	differentProof.Observation.DataInode++
	differentTime := proto.CloneOf(ack)
	differentTime.Observation.StartedAtUnixNano++
	uncommitted := proto.CloneOf(ack)
	uncommitted.RecoveryRevision = grantRevision
	for _, invalid := range []*agentpb.BackingChangePostgresRecoveryAck{differentProof, differentTime, uncommitted} {
		if err := send(invalid); err == nil {
			t.Fatalf("invalid acknowledgement routed to pending record: %v", invalid)
		}
	}
	if err := send(ack); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("record did not receive committed observation")
	}

	go func() {
		got, err := exchange.LookupBackingChangePostgresRecovery(ctx, attempt, effect, grantRevision)
		if err == nil && !proto.Equal(got, observation) {
			err = invalidBackingChangePostgresRecovery()
		}
		result <- err
	}()
	if lookup := request(); !lookup.GetLookup() || lookup.GetScope().GetGrantRevision() != grantRevision {
		t.Fatalf("lookup lost pending grant identity: %v", lookup)
	}
	if err := send(ack); err == nil {
		t.Fatal("late record acknowledgement satisfied lookup")
	}
	lookupAck := proto.CloneOf(ack)
	lookupAck.Lookup = true
	if err := send(lookupAck); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("lookup did not receive the exact observation")
	}
}
