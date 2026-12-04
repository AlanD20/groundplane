package operatorchat

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/AlanD20/groundplane/internal/infra/docker/operatorhostexec"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestChatRestrictedCommandReviewUsesExactGrant(t *testing.T) {
	tests := []struct {
		name       string
		mode       string
		rule       string
		otherHost  bool
		privileged bool
		wantReview bool
		wantRun    bool
	}{
		{name: "default asks", wantReview: true, wantRun: true},
		{name: "exact operator rule", mode: "auto", rule: "printf ok", wantRun: true},
		{name: "nonmatching rule asks", mode: "auto", rule: "printf changed", wantReview: true, wantRun: true},
		{name: "waived review", mode: "no_approval", wantRun: true},
		{name: "scope still applies", mode: "no_approval", otherHost: true},
		{name: "privileged action still asks", mode: "no_approval", privileged: true, wantReview: true, wantRun: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			primary, unrelated := ids.New(ids.KindHost), ids.New(ids.KindHost)
			var executed atomic.Int32
			tool := RestrictedHostCommandTool(
				func(_ context.Context, host Host, command operatorhostpolicy.Command) (operatorhostexec.Result, error) {
					if host.ID != primary || command.Script != "printf ok" {
						t.Errorf("dispatched host %q and command %q", host.ID, command.Script)
					}
					executed.Add(1)
					return operatorhostexec.Result{Stdout: "ok"}, nil
				},
			)
			if tt.privileged {
				tool.restrictedCommand = false
				tool.Name = "privileged_example"
			}
			target := primary
			if tt.otherHost {
				target = unrelated
			}
			model := func(_ context.Context, request operatorchatmodel.Request, _ func(string) error) (operatorchatmodel.Result, error) {
				if len(request.Messages) == 1 {
					raw, _ := json.Marshal(api.OperatorChatHostCommandRule{HostID: target, Script: "printf ok"})
					return operatorchatmodel.Result{ToolCalls: []operatorchatmodel.ToolCall{{
						ID: "command", Name: tool.Name, Arguments: raw,
					}}}, nil
				}
				return operatorchatmodel.Result{Text: "Checked."}, nil
			}
			chat, auth, id := testSession(t, model, []Tool{tool})
			auth.authority.Store(&Authority{OperatorID: "operator", CanWrite: true, Revision: "current", Hosts: []Host{
				{OperatorChatHost: api.OperatorChatHost{ID: primary, Kind: "agent", Name: "Primary"}, Generation: 1},
				{
					OperatorChatHost: api.OperatorChatHost{ID: unrelated, Kind: "agent", Name: "Unrelated"},
					Generation:       1,
				},
			}})
			access := api.OperatorChatAccess{Mode: ReadWrite, Hosts: Agents, AgentIDs: []string{primary}}
			if tt.mode != "" {
				access.HostCommandPolicy = &api.OperatorChatHostCommandPolicy{Mode: tt.mode}
			}
			if tt.rule != "" {
				access.HostCommandPolicy.Rules = []api.OperatorChatHostCommandRule{{HostID: primary, Script: tt.rule}}
			}
			ctx := t.Context()
			if _, err := chat.SetAccess(ctx, "session", id, "grant-for-command", access); err != nil {
				t.Fatal(err)
			}
			if err := chat.Send(ctx, "session", id, "send-host-command-001", api.OperatorChatMessage{Text: "Check the selected host"}); err != nil {
				t.Fatal(err)
			}
			done := untilEvent(t, chat, id, 0, func(event api.OperatorChatEvent) bool {
				return event.Kind == "done" || event.Kind == "error"
			})
			if done.Kind != "done" {
				t.Fatalf("unexpected terminal event: %+v", done)
			}
			events, _, err := chat.Events(ctx, "session", id, "", 0)
			if err != nil {
				t.Fatal(err)
			}
			var approvalID string
			for _, event := range events {
				if event.Kind == "approval" {
					approvalID = event.ApprovalID
					if !strings.Contains(event.Command, "printf ok") {
						t.Fatalf("approval omitted reviewed command: %+v", event)
					}
				}
			}
			if tt.wantReview != (approvalID != "") {
				t.Fatalf("approval = %q, want review %v", approvalID, tt.wantReview)
			}
			if approvalID != "" {
				if executed.Load() != 0 {
					t.Fatal("command ran before review")
				}
				if err := chat.Decide(ctx, "session", id, approvalID, true); err != nil {
					t.Fatal(err)
				}
				untilEvent(
					t,
					chat,
					id,
					done.Sequence,
					func(event api.OperatorChatEvent) bool { return event.Kind == "done" },
				)
			}
			want := int32(0)
			if tt.wantRun {
				want = 1
			}
			if executed.Load() != want {
				t.Fatalf("execution count = %d, want %d", executed.Load(), want)
			}
		})
	}
}
