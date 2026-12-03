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
	const privatePath = "/t/private-tenant/project/environment"
	privateService, privateTask := ids.New(ids.KindService), ids.New(ids.KindTask)
	privatePage := privatePath + "?service=" + privateService + "&task=" + privateTask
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
	if err := chat.Send(t.Context(), "session", created.ID, "named-chat-message", api.OperatorChatMessage{Text: "Review incidents"}); err != nil {
		t.Fatal(err)
	}
	untilEvent(t, chat, created.ID, 0, func(event api.OperatorChatEvent) bool {
		return event.Kind == "tool_result" && event.Status == "denied" && event.Tool == "unavailable_tool"
	})
	request := <-requests
	if strings.Contains(request.Instructions, privatePath) || strings.Contains(request.Instructions, privateService) ||
		strings.Contains(request.Instructions, privateTask) || len(request.Tools) != 0 ||
		!strings.Contains(request.Instructions, "administrator-granted Tenants") {
		t.Fatalf("unauthorized model context: %+v", request)
	}
}

// CHAT-03: inspect the provider-bound request to ensure the selected resource
// hints survive sanitization while other navigation state stays browser-local.
func TestGlobalChatForwardsOnlyTypedConsoleSelection(t *testing.T) {
	service, task, duplicate := ids.New(ids.KindService), ids.New(ids.KindTask), ids.New(ids.KindService)
	const route = "/t/demo/project/staging"
	for _, test := range []struct{ name, page, want string }{
		{
			name: "selected service and task",
			page: route + "?panel=unsafe-panel&task=" + task + "&service=" + service +
				"&token=private-query-canary#private-fragment-canary",
			want: route + "?service=" + service + "&task=" + task,
		},
		{
			name: "ambiguous or wrong resource types",
			page: route + "?service=" + service + "&service=" + duplicate + "&task=" + service,
			want: route,
		},
		{
			name: "agent identity outside the empty host grant",
			page: "/platform/agents/" + ids.New(ids.KindAgent),
			want: "/platform/agents",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			auth := &testAuthorization{}
			auth.authority.Store(&Authority{OperatorID: "operator", Revision: "global"})
			requests := make(chan operatorchatmodel.Request, 1)
			model := testModel(func(_ context.Context, request operatorchatmodel.Request,
				_ func(string) error) (operatorchatmodel.Result, error) {
				requests <- request
				return operatorchatmodel.Result{Text: "Checked."}, nil
			})
			chat := New(auth, testConnections{}, model, testKnowledge{}, nil)
			created, err := chat.Create(t.Context(), "session", "create-global-chat", api.OperatorChatCreateSession{
				ConnectionID: "connection", Page: test.page,
				OperatorChatAccess: api.OperatorChatAccess{Mode: ReadOnly, Hosts: Agents},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := chat.Send(t.Context(), "session", created.ID, "global-chat-message", api.OperatorChatMessage{Text: "Review this page"}); err != nil {
				t.Fatal(err)
			}
			untilEvent(t, chat, created.ID, 0, func(event api.OperatorChatEvent) bool { return event.Kind == "done" })
			request := <-requests
			if !strings.Contains(request.Instructions, "Console route: "+test.want+". Treat the route") {
				t.Fatalf("incorrect provider page context: %q", request.Instructions)
			}
		})
	}
}
