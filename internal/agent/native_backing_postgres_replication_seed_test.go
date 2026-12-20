package agent

import (
	"context"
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

func TestPostgresReplicationSeedExchangeAcceptsOnlyTheExactReceipt(t *testing.T) {
	at := time.Now().UTC().Add(-time.Second)
	exchange, started := nativeStartClockFixture(t, at)
	attempt, err := workexecution.DecodeAgentAttempt(started.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &at
	stage, err := backingchange.PostgresReplicationSeedStageVolume(attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.PostgresReplicationSeedReceipt{LaunchRevision: 43,
		Launch: backingchange.PostgresReplicationSeedLaunch{
			SlotReceiptEvidence: attempt.Input,
			SlotReceiptRevision: 42,
			CandidateInput:      attempt.Input,
			CandidateVolume: ids.New(
				ids.KindVolume,
			),
			HelperContainerID:  strings.Repeat("a", 64),
			HelperConfigSHA256: strings.Repeat("b", 64),
			StageVolume:        stage,
			StageStorage:       backingchange.PostgresStorageIdentity{Device: 1, Inode: 80},
			ObservedAt:         at,
			CreatedOnly:        true,
		},
		Data: backingchange.PostgresStorageIdentity{Device: 1, Inode: 81}, ManifestSHA256: strings.Repeat("c", 64),
		StartedAt: at.Add(time.Millisecond), ObservedAt: at.Add(2 * time.Millisecond)}
	report, err := executionplan.EncodePostgresReplicationSeedReport(attempt, 40, receipt)
	if err != nil {
		t.Fatal(err)
	}
	expected := executionplan.PostgresReplicationSeedAcknowledgment{
		ReceiptRevision: 44,
		RecordedAt:      at.Add(3 * time.Millisecond),
		Evidence:        workexecution.Input{ID: receipt.Launch.CandidateInput.ID, SHA256: strings.Repeat("d", 64)},
	}
	ack, err := executionplan.EncodePostgresReplicationSeedAck(report, expected)
	if err != nil {
		t.Fatal(err)
	}
	foreign := receipt
	foreign.ManifestSHA256 = strings.Repeat("e", 64)
	foreignReport, err := executionplan.EncodePostgresReplicationSeedReport(attempt, 40, foreign)
	if err != nil {
		t.Fatal(err)
	}
	foreignAck, err := executionplan.EncodePostgresReplicationSeedAck(foreignReport, expected)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for range 2 {
		type result struct {
			ack executionplan.PostgresReplicationSeedAcknowledgment
			err error
		}
		returned := make(chan result, 1)
		go func() {
			accepted, err := exchange.reportPostgresReplicationSeed(ctx, report)
			returned <- result{ack: accepted, err: err}
		}()
		select {
		case outgoing := <-exchange.outgoing:
			if !proto.Equal(outgoing.GetBackingChangePostgresReplicationSeedReport(), report) {
				t.Fatal("seed receipt replay sent a different report")
			}
		case <-ctx.Done():
			t.Fatal("Agent did not send the seed report")
		}
		reply := func(ack *agentpb.BackingChangePostgresReplicationSeedAck) (bool, error) {
			return exchange.accept(
				&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationSeedAck{
					BackingChangePostgresReplicationSeedAck: ack,
				}},
			)
		}
		if handled, err := reply(foreignAck); !handled || err == nil {
			t.Fatalf("another manifest's receipt reached the waiter: %t %v", handled, err)
		}
		if handled, err := reply(ack); !handled || err != nil {
			t.Fatalf("exact seed receipt could not reach waiter: %t %v", handled, err)
		}
		select {
		case got := <-returned:
			if got.err != nil || got.ack != expected {
				t.Fatalf("seed receipt replay changed results: %+v", got)
			}
		case <-ctx.Done():
			t.Fatal("Agent did not receive the seed acknowledgment")
		}
	}
}
