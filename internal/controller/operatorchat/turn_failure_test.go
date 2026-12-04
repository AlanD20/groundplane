package operatorchat

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// CHAT-01: an interrupted model continuation must leave the original native
// tool result visible, with no automatic tool replay or completion claim.
func TestTurnFailureRetainsCompletedToolResultsWithoutReplay(t *testing.T) {
	const failure = "AI provider could not complete the response"
	const result = "health: healthy"
	var providerCalls, toolExecutions atomic.Int32
	model := func(_ context.Context, request operatorchatmodel.Request, _ func(string) error) (
		operatorchatmodel.Result, error,
	) {
		if providerCalls.Add(1) == 1 {
			return operatorchatmodel.Result{ToolCalls: []operatorchatmodel.ToolCall{{
				ID: "get-health", Name: "inspect_service", Arguments: json.RawMessage(`{}`),
			}}}, nil
		}
		outputs := request.Messages[len(request.Messages)-1].ToolResults
		if len(outputs) != 1 || outputs[0].CallID != "get-health" || outputs[0].Output != result {
			t.Error("continuation did not receive the original tool result")
		}
		return operatorchatmodel.Result{}, errs.New(errs.KindRequestUnavailable, failure)
	}
	inspect := Tool{
		Tool: operatorchatmodel.Tool{Name: "inspect_service"},
		Plan: func(context.Context, Authority, json.RawMessage) (Action, error) {
			return Action{Target: "Service"}, nil
		},
		Execute: func(context.Context, Authority, Action, string) (Outcome, error) {
			toolExecutions.Add(1)
			return Outcome{Text: result}, nil
		},
	}
	chat, _, id := testSession(t, model, []Tool{inspect})
	ctx := t.Context()
	const key = "send-terminal-tool-test"
	message := api.OperatorChatMessage{Text: "Check service health"}
	if err := chat.Send(ctx, "session", id, key, message); err != nil {
		t.Fatal(err)
	}
	terminal := untilEvent(t, chat, id, 0, func(event api.OperatorChatEvent) bool {
		return event.Kind == "error" || event.Kind == "done"
	})
	if terminal.Kind != "error" || !strings.HasPrefix(terminal.Text, failure) ||
		!strings.Contains(terminal.Text, "Tool activity") || !strings.Contains(terminal.Text, "Accepted Tasks") {
		t.Fatalf("failed continuation did not describe the retained tool activity: %+v", terminal)
	}
	events, _, err := chat.Events(ctx, "session", id, "", 0)
	if err != nil || len(events) != 4 || events[1].Kind != "tool_started" || events[2].Kind != "tool_result" ||
		events[2].Tool != inspect.Name || events[2].Text != result || events[2].Status != "completed" {
		t.Fatalf("unexpected ordered tool evidence: %+v, %v", events, err)
	}
	if err := chat.Send(ctx, "session", id, key, message); err != nil {
		t.Fatal(err)
	}
	replayed, _, err := chat.Events(ctx, "session", id, "", terminal.Sequence)
	if err != nil || len(replayed) != 0 || providerCalls.Load() != 2 || toolExecutions.Load() != 1 {
		t.Fatalf("failed continuation retried provider or tool work: %+v, %v", replayed, err)
	}
}
