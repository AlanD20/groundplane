package operatorchat

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestNamedTenantGrantOmitsPageAndRejectsAnUnmarkedTool(t *testing.T) {
	const privatePage = "/t/private-tenant/project/environment"
	tenant := ids.New(ids.KindTenant)
	auth := &testAuthorization{}
	auth.authority.Store(&Authority{OperatorID: "operator", Revision: "named", TenantIDs: []string{tenant}})
	requests := make(chan operatorchatmodel.Request, 1)
	model := testModel(func(_ context.Context, request operatorchatmodel.Request,
		_ func(string) error) (operatorchatmodel.Result, error) {
		if request.Messages[len(request.Messages)-1].Role == "tool" {
			return operatorchatmodel.Result{Text: "Checked."}, nil
		}
		requests <- request
		return operatorchatmodel.Result{ToolCalls: []operatorchatmodel.ToolCall{{
			ID: "attempt", Name: "global_journal", Arguments: json.RawMessage("{}"),
		}}}, nil
	})
	chat := New(auth, testConnections{}, model, testKnowledge{}, []Tool{{
		Tool: operatorchatmodel.Tool{Name: "global_journal", Schema: json.RawMessage("{}")},
		Plan: func(context.Context, Authority, json.RawMessage) (Action, error) {
			t.Error("named Tenant grant invoked an unmarked global tool")
			return Action{}, nil
		},
		Execute: func(context.Context, Authority, Action, string) (Outcome, error) {
			t.Error("named Tenant grant executed an unmarked global tool")
			return Outcome{}, nil
		},
	}})
	created, err := chat.Create(t.Context(), "session", "create-named-chat", api.OperatorChatCreateSession{
		ConnectionID: "connection", Page: privatePage,
		OperatorChatAccess: api.OperatorChatAccess{Mode: ReadOnly, Hosts: All},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := chat.Send(t.Context(), "session", created.ID, "named-chat-message", "Review incidents"); err != nil {
		t.Fatal(err)
	}
	untilEvent(t, chat, created.ID, 0, func(event api.OperatorChatEvent) bool {
		return event.Kind == "tool_result" && event.Status == "denied" && event.Tool == "unavailable_tool"
	})
	request := <-requests
	if strings.Contains(request.Instructions, privatePage) || len(request.Tools) != 0 ||
		!strings.Contains(request.Instructions, "administrator-granted Tenants") {
		t.Fatalf("unauthorized model context: %+v", request)
	}
}
