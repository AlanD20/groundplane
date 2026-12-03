package operatorchat

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatsecret"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/pkg/api"
)

const syntheticSecret = `{"probe":"synthetic-secret-canary"}`

type testSecretResolver struct{ reads atomic.Int32 }

func (*testSecretResolver) Resolve(
	context.Context,
	operatorchatsecret.Scope,
	string,
) (operatorchatsecret.Reference, error) {
	return operatorchatsecret.Reference{}, nil
}

func (resolver *testSecretResolver) Use(
	_ context.Context,
	_ operatorchatsecret.Scope,
	_ operatorchatsecret.Reference,
	consume secretvalue.PlaintextConsumer,
) error {
	resolver.reads.Add(1)
	return consume([]byte(syntheticSecret))
}

type testSecretConnection struct {
	testConnections
	revision atomic.Int64
}

func (connection *testSecretConnection) secretDestination(
	_ context.Context,
	_, id, selection string,
) (secretDestination, error) {
	return secretDestination{
		view:  api.OperatorChatConnection{ID: id, Label: "Fixture account", Provider: operatorchatmodel.OpenAI},
		model: selection, revision: connection.revision.Load(),
	}, nil
}

type testSecretModel struct {
	testModel
	disclosures atomic.Int32
	t           *testing.T
}

func (model *testSecretModel) CheckApprovedSecretFormat(
	_ context.Context, request operatorchatmodel.Request, format operatorchatmodel.SecretFormat, value []byte,
) (bool, error) {
	model.disclosures.Add(1)
	if string(value) != syntheticSecret || request.Model != "fixture" || format != operatorchatmodel.SecretJSON {
		model.t.Error("disclosure did not use the exact approved input and model")
	}
	return true, nil
}

func TestSecretConsentIsSeparateFromCommandReviewAndBoundToDestination(t *testing.T) {
	for _, tt := range []struct {
		name, tool               string
		changeDestination, allow bool
		wantReads, wantShares    int32
	}{
		{name: "local check", tool: localSecretTool, allow: true, wantReads: 1},
		{name: "declined disclosure", tool: providerSecretTool},
		{name: "changed destination", tool: providerSecretTool, allow: true, changeDestination: true},
		{name: "one disclosure", tool: providerSecretTool, allow: true, wantReads: 1, wantShares: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resolver := &testSecretResolver{}
			connection := &testSecretConnection{}
			connection.revision.Store(1)
			input, err := json.Marshal(
				secretCheckInput{ID: ids.New(ids.KindSecret), Format: operatorchatmodel.SecretJSON},
			)
			if err != nil {
				t.Fatal(err)
			}
			model := &testSecretModel{t: t}
			model.testModel = func(_ context.Context, request operatorchatmodel.Request, _ func(string) error) (operatorchatmodel.Result, error) {
				for _, message := range request.Messages {
					if strings.Contains(message.Text, "synthetic-secret-canary") {
						t.Error("ordinary chat received Secret plaintext")
					}
				}
				if len(request.Messages) == 1 {
					return operatorchatmodel.Result{ToolCalls: []operatorchatmodel.ToolCall{
						{ID: "check", Name: tt.tool, Arguments: input},
					}}, nil
				}
				return operatorchatmodel.Result{Text: "Awaiting consent."}, nil
			}
			auth := &testAuthorization{}
			hostID := ids.New(ids.KindHost)
			auth.authority.Store(&Authority{
				OperatorID: "operator", CanWrite: true, Revision: "current",
				Hosts: []Host{{OperatorChatHost: api.OperatorChatHost{ID: hostID, Kind: "agent"}, Generation: 1}},
			})
			chat := New(auth, connection, model, testKnowledge{}, SecretFormatTools(resolver))
			ctx := t.Context()
			view, err := chat.Create(ctx, "session", "create-secret-chat", api.OperatorChatCreateSession{
				ConnectionID: "connection",
				OperatorChatAccess: api.OperatorChatAccess{
					Mode: ReadOnly, Hosts: Agents,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := chat.SetAccess(ctx, "session", view.ID, "update-secret-scope", api.OperatorChatAccess{
				Mode: ReadWrite, Hosts: Agents, AgentIDs: []string{hostID},
				HostCommandPolicy: &api.OperatorChatHostCommandPolicy{Mode: "no_approval"},
			}); err != nil {
				t.Fatal(err)
			}
			if err := chat.Send(ctx, "session", view.ID, "send-secret-format", api.OperatorChatMessage{Text: "Check format"}); err != nil {
				t.Fatal(err)
			}
			proposal := untilEvent(t, chat, view.ID, 0, func(event api.OperatorChatEvent) bool {
				return event.Kind == "approval"
			})
			done := untilEvent(t, chat, view.ID, proposal.Sequence, func(event api.OperatorChatEvent) bool {
				return event.Kind == "done"
			})
			if resolver.reads.Load() != 0 || model.disclosures.Load() != 0 {
				t.Fatal("Secret was accessed before consent")
			}
			if tt.tool == providerSecretTool && (!strings.Contains(proposal.Text, "Fixture account") ||
				!strings.Contains(proposal.Text, "connection") || !strings.Contains(proposal.Text, "using fixture")) {
				t.Fatal("disclosure approval omitted the destination")
			}
			if tt.changeDestination {
				connection.revision.Add(1)
			}
			for range 2 {
				if err := chat.Decide(ctx, "session", view.ID, proposal.ApprovalID, tt.allow); err != nil {
					t.Fatal(err)
				}
			}
			result := untilEvent(t, chat, view.ID, done.Sequence, func(event api.OperatorChatEvent) bool {
				return event.Kind == "tool_result" && event.ApprovalID == proposal.ApprovalID
			})
			if resolver.reads.Load() != tt.wantReads || model.disclosures.Load() != tt.wantShares {
				t.Fatalf("unexpected reads %d or disclosures %d", resolver.reads.Load(), model.disclosures.Load())
			}
			if tt.wantReads != 0 && result.Text != "The Secret matches the json format." {
				t.Fatal("approved action did not return only the format result")
			}
			if tt.changeDestination && result.Status != "failed" {
				t.Fatal("changed destination did not invalidate the proposal")
			}
		})
	}
}
