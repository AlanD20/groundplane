package agent

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeBackingChangePostgresShutdownBindsExactProof(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	effect := backingchange.Effect{Plan: attempt.Input, Sequence: 1, Step: backingchange.VerifyCandidate}
	const grantRevision = 18
	digest := sha256.Sum256([]byte("pg_control"))
	shutdown := &agentpb.BackingChangePostgresShutdown{
		ContainerId: strings.Repeat("a", 64), StartedAtUnixNano: assigned.Add(time.Millisecond).UnixNano(),
		FinishedAtUnixNano: time.Now().UnixNano(), ControlSha256: digest[:],
	}
	missingDigest := proto.CloneOf(shutdown)
	missingDigest.ControlSha256 = nil
	reversed := proto.CloneOf(shutdown)
	reversed.FinishedAtUnixNano = reversed.StartedAtUnixNano
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, invalid := range []*agentpb.BackingChangePostgresShutdown{missingDigest, reversed} {
		if err := exchange.RecordBackingChangePostgresShutdown(ctx, attempt, effect, grantRevision, invalid); err == nil ||
			ctx.Err() != nil {
			t.Fatalf("accepted invalid shutdown proof: %v", invalid)
		}
	}
	request := func() *agentpb.BackingChangePostgresShutdownRequest {
		t.Helper()
		select {
		case outgoing := <-exchange.outgoing:
			return outgoing.GetBackingChangePostgresShutdownRequest()
		case <-ctx.Done():
			t.Fatal("shutdown observation request did not reach native stream")
			return nil
		}
	}
	send := func(ack *agentpb.BackingChangePostgresShutdownAck) error {
		t.Helper()
		handled, err := exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresShutdownAck{
				BackingChangePostgresShutdownAck: ack,
			}},
		)
		if !handled {
			t.Fatal("native stream did not recognize shutdown acknowledgement")
		}
		return err
	}
	result := make(chan error, 1)
	go func() {
		result <- exchange.RecordBackingChangePostgresShutdown(ctx, attempt, effect, grantRevision, shutdown)
	}()
	record := request()
	if !proto.Equal(record.GetRecord(), shutdown) || !record.GetScope().GetLookup() ||
		!proto.Equal(
			record.GetScope().GetAttempt(),
			start.GetAttempt(),
		) || record.GetScope().GetGrantRevision() != grantRevision {
		t.Fatalf("record mode or exact pending grant changed on outbound stream: %v", record)
	}
	ack := &agentpb.BackingChangePostgresShutdownAck{
		Attempt: start.GetAttempt(), GrantRevision: grantRevision, Shutdown: shutdown, ShutdownRevision: grantRevision + 1,
	}
	differentProof := proto.CloneOf(ack)
	differentProof.Shutdown.ControlSha256[0] ^= 1
	if err := send(differentProof); err == nil {
		t.Fatal("foreign control digest satisfied pending record")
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
		t.Fatal("record did not receive committed shutdown proof")
	}

	go func() {
		_, err := exchange.LookupBackingChangePostgresShutdown(ctx, attempt, effect, grantRevision)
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
	lookupAck.Shutdown.FinishedAtUnixNano = attempt.Deadline.UnixNano()
	if err := send(lookupAck); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("lookup returned a shutdown outside its attempt window")
		}
	case <-ctx.Done():
		t.Fatal("lookup did not validate the returned observation")
	}
}
