package operatorchat

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestTurnSummarizesCompletedToolsAtBudget(t *testing.T) {
	const summary = "The inspected services are healthy."
	for _, test := range []struct {
		name        string
		batches     []int
		wantsTools  int
		forgedCall  bool
		wantSummary string
	}{
		{"exact budget", []int{8}, 8, false, summary},
		{"oversized next batch", []int{7, 2}, 7, false, summary},
		{"synthesis requests another tool", []int{8}, 8, true, "This reply reached its tool limit"},
	} {
		t.Run(test.name, func(t *testing.T) {
			inference, executed := 0, 0
			model := func(_ context.Context, request operatorchatmodel.Request, emit func(string) error) (
				operatorchatmodel.Result, error,
			) {
				inference++
				if len(request.Tools) != 0 && inference <= len(test.batches) {
					calls := make([]operatorchatmodel.ToolCall, 0, test.batches[inference-1])
					for i := range test.batches[inference-1] {
						calls = append(calls, operatorchatmodel.ToolCall{
							ID:   strconv.Itoa(inference) + "-" + strconv.Itoa(i),
							Name: "inspect_service", Arguments: json.RawMessage(`{}`),
						})
					}
					return operatorchatmodel.Result{ToolCalls: calls}, nil
				}
				if len(request.Tools) != 0 || inference != len(test.batches)+1 {
					t.Error("expected exactly one final inference without tools")
				}
				var results []operatorchatmodel.ToolResult
				for _, message := range request.Messages {
					results = append(results, message.ToolResults...)
				}
				if len(results) != test.wantsTools || results[0].Output != "health: healthy" {
					t.Errorf("synthesis did not receive the completed checks: %+v", results)
				}
				if test.forgedCall {
					return operatorchatmodel.Result{ToolCalls: []operatorchatmodel.ToolCall{{
						ID: "unexpected", Name: "inspect_service", Arguments: json.RawMessage(`{}`),
					}}}, emit("I will run one more check.")
				}
				return operatorchatmodel.Result{Text: summary}, emit(summary)
			}
			inspect := Tool{
				Tool: operatorchatmodel.Tool{Name: "inspect_service"},
				Plan: func(context.Context, Authority, json.RawMessage) (Action, error) {
					return Action{Target: "Service"}, nil
				},
				Execute: func(context.Context, Authority, Action, string) (Outcome, error) {
					executed++
					return Outcome{Text: "health: healthy"}, nil
				},
			}
			chat, _, _ := testSession(t, model, []Tool{inspect})
			history := testHistory{}
			chat.AttachHistory(history)
			ctx := t.Context()
			view, err := chat.Create(ctx, "session", "create-budget-test", api.OperatorChatCreateSession{
				ConnectionID: "connection",
				OperatorChatAccess: api.OperatorChatAccess{
					Mode: ReadOnly, Hosts: Agents, AgentIDs: []string{"alpha"},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := chat.Send(ctx, "session", view.ID, "send-budget-test", api.OperatorChatMessage{Text: "Check service health"}); err != nil {
				t.Fatal(err)
			}
			terminal := untilEvent(t, chat, view.ID, 0, func(event api.OperatorChatEvent) bool {
				return event.Kind == "done" || event.Kind == "error"
			})
			if terminal.Kind != "done" || executed != test.wantsTools {
				t.Fatalf("turn ended with %+v after %d tool calls, want %d", terminal, executed, test.wantsTools)
			}
			events, _, err := chat.Events(ctx, "session", view.ID, "", 0)
			if err != nil {
				t.Fatal(err)
			}
			var received string
			for _, event := range events {
				if event.Kind == "text" {
					received += event.Text
				}
			}
			messages := history[view.ID].messages
			if !strings.HasPrefix(received, test.wantSummary) || len(messages) != 2 || messages[1].Text != received {
				t.Fatalf("expected one durable summary, got live %q and saved %+v", received, messages)
			}
		})
	}
}
