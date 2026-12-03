package operatorchatlogs

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/servicelogs"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestServiceLogToolDisclosesOnlyNormalizedIndicators(t *testing.T) {
	serviceID := ids.New(ids.KindService)
	hostID := ids.New(ids.KindHost)
	foreignID := ids.New(ids.KindService)
	now := time.Now().Add(-30 * time.Second)
	stream := &logFixture{events: make(chan *agentpb.LogEvent, 6)}
	stream.events <- sample(serviceID, now.Add(-time.Minute), "Readiness check timed out at API_TOKEN=private-marker")
	stream.events <- sample(serviceID, now, "dial 10.77.88.99:5432: connection refused password=password-marker")
	stream.events <- sample(serviceID, now, "no recognized indicator: unrelated-secret-marker")
	stream.events <- sample(foreignID, now, "permission denied")
	stream.events <- sample(serviceID, now.Add(-20*time.Minute), "OOMKilled")
	truncated := sample(serviceID, now, "healthcheck timeout")
	truncated.Truncated = true
	stream.events <- truncated
	close(stream.events)
	source := servicelogs.ServingDiagnostic{ServiceID: serviceID, HostID: hostID, AgentID: ids.New(ids.KindAgent)}
	tool := diagnosticTool(
		func(context.Context, string) (servicelogs.ServingDiagnostic, error) { return source, nil },
		func(_ context.Context, selected servicelogs.ServingDiagnostic, generation uint64, tail uint32) (subscription, error) {
			if selected != source || generation != 3 || tail != linesLimit {
				t.Fatalf(
					"diagnostic opened the wrong source, enrollment or read window: %+v %d %d",
					selected,
					generation,
					tail,
				)
			}
			return stream, nil
		},
	)
	actor := operatorchat.Authority{OperatorID: "operator", Hosts: []operatorchat.Host{{
		OperatorChatHost: api.OperatorChatHost{ID: hostID, Kind: "agent"}, Generation: 3,
	}}}
	args, err := json.Marshal(input{ServiceID: serviceID})
	if err != nil {
		t.Fatal(err)
	}
	action, err := tool.Plan(t.Context(), actor, args)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tool.Plan(t.Context(), operatorchat.Authority{OperatorID: "operator"}, args); err == nil {
		t.Fatal("diagnostic planned an ungranted Host")
	}
	replaced := operatorchat.Authority{
		OperatorID: actor.OperatorID,
		Hosts:      append([]operatorchat.Host(nil), actor.Hosts...),
	}
	replaced.Hosts[0].Generation++
	if _, err := tool.Execute(t.Context(), replaced, action, ""); err == nil {
		t.Fatal("diagnostic permitted a replaced host enrollment")
	}
	outcome, err := tool.Execute(t.Context(), actor, action, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{"private-marker", "password-marker", "unrelated-secret-marker", "10.77.88.99", foreignID} {
		if strings.Contains(outcome.Text, private) {
			t.Fatal("diagnostic output disclosed raw data")
		}
	}
	var result summary
	if err := json.Unmarshal([]byte(outcome.Text), &result); err != nil {
		t.Fatal(err)
	}
	if result.Status != "stream_ended" || result.DiagnosticLines != 2 || result.LinesInWindow != 4 ||
		result.Counts["readiness_timeout"] != 1 || result.Counts["connection_refused"] != 1 || len(result.Counts) != 2 ||
		result.FirstMatch == nil || result.LastMatch == nil || result.FirstMatch.Second() != 0 ||
		!stream.canceledWithLiveDeadline {
		t.Fatalf("wrong bounded diagnostic projection: %+v", result)
	}
}

func TestServiceLogDiagnosticCancelsNativeSubscriptionWithLiveDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream := &logFixture{events: make(chan *agentpb.LogEvent)}
	_, err := readRecent(ctx, func(context.Context, string, uint32, bool) (subscription, error) {
		cancel()
		return stream, nil
	}, ids.New(ids.KindService), time.Now(), time.Second)
	if !errors.Is(err, context.Canceled) || !stream.canceledWithLiveDeadline {
		t.Fatalf("diagnostic did not cancel its native subscription after caller cancellation: %v", err)
	}
}

type logFixture struct {
	events                   chan *agentpb.LogEvent
	canceledWithLiveDeadline bool
}

func (fixture *logFixture) Events() <-chan *agentpb.LogEvent { return fixture.events }

func (fixture *logFixture) Cancel(ctx context.Context) {
	deadline, bounded := ctx.Deadline()
	fixture.canceledWithLiveDeadline = bounded && time.Now().Before(deadline) && ctx.Err() == nil
}

func sample(serviceID string, timestamp time.Time, line string) *agentpb.LogEvent {
	return &agentpb.LogEvent{ServiceId: serviceID, Timestamp: timestamppb.New(timestamp), Line: line}
}
