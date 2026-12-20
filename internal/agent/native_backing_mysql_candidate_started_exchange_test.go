package agent

import (
	"context"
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

func TestMySQLCandidateStartedExchangeReplaysTheExactReport(t *testing.T) {
	at := time.Now().UTC().Add(-time.Second)
	exchange, started := nativeStartClockFixture(t, at)
	attempt, err := workexecution.DecodeAgentAttempt(started.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &at
	intent := nativeMySQLStartIntentFixture(t, attempt)
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	report, err := executionplan.EncodeMySQLCandidateStartedReport(
		attempt,
		executionplan.MySQLCandidateStartedWireObservation{
			Intent: executionplan.MySQLCandidateStartWireIntent{
				Grant:          intent.Grant,
				GrantRevision:  intent.GrantRevision,
				FinalDataProof: intent.FinalDataProof,
				Candidate:      intent.Candidate,
			},
			DispatchRevision: 43, StartedAt: at, ObservedAt: at, Network: network, EndpointID: strings.Repeat("3", 64), Address: "10.1.1.1",
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.Receipt{
		Effect:   intent.Grant,
		Observed: intent.Grant.Target,
		Proof:    nativeMySQLStartTestRef("a"),
	}
	ack, err := executionplan.EncodeMySQLCandidateStartedAck(report, receipt, 44)
	if err != nil {
		t.Fatal(err)
	}
	foreignReport := proto.CloneOf(report)
	foreignReport.Address = "10.1.1.2"
	foreignAck, err := executionplan.EncodeMySQLCandidateStartedAck(foreignReport, receipt, 44)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		receipt  backingchange.Receipt
		revision int64
		err      error
	}
	for range 2 {
		returned := make(chan result, 1)
		go func() {
			got, revision, err := exchange.reportMySQLCandidateStarted(ctx, report)
			returned <- result{receipt: got, revision: revision, err: err}
		}()
		select {
		case outgoing := <-exchange.outgoing:
			if !proto.Equal(outgoing.GetBackingChangeMysqlCandidateStartedReport(), report) {
				t.Fatal("the Agent replaced the started observation when replaying it")
			}
		case <-ctx.Done():
			t.Fatal("Agent did not send the native report")
		}
		reply := func(value *agentpb.BackingChangeMySQLCandidateStartedAck) (bool, error) {
			return exchange.accept(
				&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlCandidateStartedAck{
					BackingChangeMysqlCandidateStartedAck: value,
				}},
			)
		}
		if handled, err := reply(foreignAck); !handled || err == nil {
			t.Fatalf("the waiter accepted another endpoint's receipt: %t %v", handled, err)
		}
		if handled, err := reply(ack); !handled || err != nil {
			t.Fatalf("the waiter rejected the exact started receipt: %t %v", handled, err)
		}
		select {
		case got := <-returned:
			if got.err != nil || got.receipt != receipt || got.revision != 44 {
				t.Fatalf("native receipt replay changed results: %+v", got)
			}
		case <-ctx.Done():
			t.Fatal("Agent did not receive the exact native receipt")
		}
	}
}
