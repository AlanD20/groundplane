package operatorchat

import (
	"context"
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type testAuthorization struct {
	authority atomic.Pointer[Authority]
}

func (authorization *testAuthorization) Authorize(_ context.Context, _ string) (Authority, error) {
	return *authorization.authority.Load(), nil
}

type testConnections struct{}

func (testConnections) Inference(context.Context, string, string) (operatorchatmodel.Request, error) {
	return operatorchatmodel.Request{Provider: operatorchatmodel.OpenAI, Model: "fixture"}, nil
}

func (testConnections) ResolveModel(context.Context, string, string, string) (string, error) {
	return "fixture", nil
}

func (testConnections) Delete(context.Context, string, string) error { return nil }

type testModelSelection struct {
	testConnections
	selectModel func(context.Context, string) (string, error)
}

func (connection testModelSelection) ResolveModel(ctx context.Context, _, _, model string) (string, error) {
	return connection.selectModel(ctx, model)
}

type blockingConnectionDelete struct {
	testConnections
	started chan struct{}
	release chan struct{}
}

func (connection blockingConnectionDelete) Delete(ctx context.Context, _, _ string) error {
	close(connection.started)
	select {
	case <-connection.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type testKnowledge struct{}

func (testKnowledge) ConsoleGuidanceAvailable() bool { return false }
func (testKnowledge) Primer(bool) string             { return "Installed Groundplane reference fixture" }

type testModel func(context.Context, operatorchatmodel.Request, func(string) error) (operatorchatmodel.Result, error)

func (model testModel) Stream(
	ctx context.Context,
	request operatorchatmodel.Request,
	emit func(string) error,
) (operatorchatmodel.Result, error) {
	return model(ctx, request, emit)
}

func testSession(
	t *testing.T, model testModel, tools []Tool,
) (*Service, *testAuthorization, string) {
	t.Helper()
	auth := &testAuthorization{}
	auth.authority.Store(&Authority{
		OperatorID: "operator", CanWrite: true, Revision: "current",
		Hosts: []Host{
			{OperatorChatHost: api.OperatorChatHost{ID: "controller", Name: "Controller", Kind: Control}},
			{OperatorChatHost: api.OperatorChatHost{ID: "alpha", Name: "Alpha", Kind: "agent"}, Generation: 1},
			{OperatorChatHost: api.OperatorChatHost{ID: "beta", Name: "Beta", Kind: "agent"}, Generation: 4},
		},
	})
	chat := New(auth, testConnections{}, model, testKnowledge{}, tools)
	view, err := chat.Create(t.Context(), "session", "create-test-chat", api.OperatorChatCreateSession{
		ConnectionID: "connection",
		OperatorChatAccess: api.OperatorChatAccess{
			Mode: ReadOnly, Hosts: Agents, AgentIDs: []string{"alpha"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return chat, auth, view.ID
}

func TestChatControlRetriesDoNotReapply(t *testing.T) {
	chat, _, id := testSession(t, nil, nil)
	ctx := t.Context()
	replayed, err := chat.Create(ctx, "session", "create-test-chat", api.OperatorChatCreateSession{
		ConnectionID:       "connection",
		OperatorChatAccess: api.OperatorChatAccess{Mode: ReadOnly, Hosts: Agents, AgentIDs: []string{"alpha"}},
	})
	if err != nil || replayed.ID != id {
		t.Fatalf("create replay returned %q, want %q: %v", replayed.ID, id, err)
	}
	write := api.OperatorChatAccess{Mode: ReadWrite, Hosts: Control}
	if _, err := chat.SetAccess(ctx, "session", id, "grant-write-scope", write); err != nil {
		t.Fatal(err)
	}
	if _, err := chat.SetAccess(ctx, "session", id, "restore-read-only", api.OperatorChatAccess{
		Mode: ReadOnly, Hosts: Agents,
	}); err != nil {
		t.Fatal(err)
	}
	replayed, err = chat.SetAccess(ctx, "session", id, "grant-write-scope", write)
	if err != nil || replayed.Mode != ReadOnly || replayed.Hosts != Agents {
		t.Fatalf("access replay changed current scope: %+v, %v", replayed, err)
	}
	for range 2 {
		if err := chat.Stop(ctx, "session", id, "stop-current-turn"); err != nil {
			t.Fatal(err)
		}
	}
	events, _, err := chat.Events(ctx, "session", id, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 3 || events[2].Kind != "stopped" {
		t.Fatalf("want two scope changes and one stop, got %+v", events)
	}
	for range 2 {
		if err := chat.Delete(ctx, "session", id); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := chat.Events(ctx, "session", id, "", 0); err == nil {
		t.Fatal("deleted transcript remains available")
	}
}

func TestChatUsesSelectedModelAcrossCreationReplayAndTurns(t *testing.T) {
	models := make(chan string, 1)
	chat, _, _ := testSession(t, func(
		_ context.Context, request operatorchatmodel.Request, _ func(string) error,
	) (operatorchatmodel.Result, error) {
		models <- request.Model
		return operatorchatmodel.Result{Text: "fixture"}, nil
	}, nil)
	var catalogReads int
	chat.connections = testModelSelection{selectModel: func(_ context.Context, model string) (string, error) {
		catalogReads++
		if catalogReads == 1 && model == "chosen" {
			return model, nil
		}
		return "", errs.New(errs.KindRequestUnavailable, "fixture model catalog unavailable")
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	input := api.OperatorChatCreateSession{
		ConnectionID: "connection", Model: "chosen",
		OperatorChatAccess: api.OperatorChatAccess{Mode: ReadOnly, Hosts: Agents},
	}
	created, err := chat.Create(ctx, "session", "create-with-model", input)
	if err != nil || created.Model != "chosen" {
		t.Fatalf("create did not return selected model: %+v, %v", created, err)
	}
	replayed, err := chat.Create(ctx, "session", "create-with-model", input)
	if err != nil || replayed.ID != created.ID || replayed.Model != created.Model || catalogReads != 1 {
		t.Fatalf("creation replay changed model or consulted catalog again: %+v, %v", replayed, err)
	}
	input.Model = "changed"
	_, err = chat.Create(ctx, "session", "create-with-model", input)
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict || catalogReads != 1 {
		t.Fatalf("different model reused the same creation key: %v", err)
	}
	if err := chat.Send(ctx, "session", created.ID, "send-with-chosen", api.OperatorChatMessage{Text: "Inspect the Agent"}); err != nil {
		t.Fatal(err)
	}
	select {
	case model := <-models:
		if model != "chosen" {
			t.Fatalf("inference used %q, want the session's chosen model", model)
		}
	case <-ctx.Done():
		t.Fatalf("waiting for inference: %v", ctx.Err())
	}
}

func TestDisconnectFencesCreationAfterCatalogLookup(t *testing.T) {
	chat, _, _ := testSession(t, nil, nil)
	started, release := make(chan struct{}), make(chan struct{})
	chat.connections = testModelSelection{selectModel: func(ctx context.Context, model string) (string, error) {
		close(started)
		select {
		case <-release:
			return model, nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	created := make(chan error, 1)
	go func() {
		_, err := chat.Create(ctx, "session", "create-with-model", api.OperatorChatCreateSession{
			ConnectionID: "connection", Model: "chosen",
			OperatorChatAccess: api.OperatorChatAccess{Mode: ReadOnly, Hosts: Agents},
		})
		created <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatalf("waiting for catalog: %v", ctx.Err())
	}
	if err := chat.Disconnect(ctx, "operator", "connection"); err != nil {
		t.Fatal(err)
	}
	close(release)
	err := <-created
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
		t.Fatalf("in-flight catalog lookup created a session after a completed disconnect: %v", err)
	}
}

func untilEvent(
	t *testing.T, service *Service, id string, after uint64, predicate func(api.OperatorChatEvent) bool,
) api.OperatorChatEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	for {
		events, changed, err := service.Events(ctx, "session", id, "", after)
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range events {
			after = event.Sequence
			if predicate(event) {
				return event
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("expected chat event did not arrive")
		case <-changed:
		}
	}
}

// CHAT-01. A forged model tool call cannot write in read-only mode. Enabling
// writes only permits a proposal, and a retried approval executes the plan once.
func TestVerifiedApprovalOwnsTheExactEffect(t *testing.T) {
	var executions atomic.Int32
	var available []string
	fake := func(_ context.Context, request operatorchatmodel.Request, emit func(string) error) (operatorchatmodel.Result, error) {
		last := request.Messages[len(request.Messages)-1]
		if last.Role == "tool" {
			if len(request.Tools) != 0 {
				// The reviewed result tells the provider what awaits approval without supplying the operator-only command.
				if len(last.ToolResults) != 1 ||
					!strings.Contains(
						last.ToolResults[0].Output,
						"the action awaits separate operator approval\nReviewed Alpha",
					) ||
					strings.Contains(last.ToolResults[0].Output, "df -h /") {
					t.Error("provider did not receive only the allowlisted approval summary")
				}
			}
			return operatorchatmodel.Result{Text: "Checked."}, emit("Checked.")
		}
		available = nil
		for _, tool := range request.Tools {
			available = append(available, tool.Name)
		}
		return operatorchatmodel.Result{ToolCalls: []operatorchatmodel.ToolCall{{
			ID: "call_1", Name: "approved_command", Arguments: json.RawMessage(`{"host":"alpha"}`),
		}}}, nil
	}
	tool := Tool{
		Tool: operatorchatmodel.Tool{Name: "approved_command"}, Host: true, Writes: true,
		Plan: func(_ context.Context, _ Authority, input json.RawMessage) (Action, error) {
			return Action{
				HostID:      "alpha",
				Target:      "Alpha",
				Revision:    "generation-1",
				Command:     "df -h /",
				Input:       input,
				ModelReview: "Reviewed Alpha",
			}, nil
		},
		Execute: func(_ context.Context, _ Authority, _ Action, _ string) (Outcome, error) {
			executions.Add(1)
			return Outcome{Text: "exit status 0"}, nil
		},
	}
	chat, _, id := testSession(t, fake, []Tool{tool})
	if err := chat.Send(t.Context(), "session", id, "read-only-turn-key", api.OperatorChatMessage{Text: "Inspect disk"}); err != nil {
		t.Fatal(err)
	}
	readDone := untilEvent(t, chat, id, 0, func(event api.OperatorChatEvent) bool { return event.Kind == "done" })
	if len(available) != 0 || executions.Load() != 0 {
		t.Fatal("read-only chat exposed or executed a mutation")
	}
	if _, err := chat.SetAccess(t.Context(), "session", id, "update-test-scope", api.OperatorChatAccess{
		Mode: ReadWrite, Hosts: Agents, AgentIDs: []string{"alpha"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := chat.Send(t.Context(), "session", id, "approved-turn-key", api.OperatorChatMessage{Text: "Inspect disk"}); err != nil {
		t.Fatal(err)
	}
	proposal := untilEvent(t, chat, id, readDone.Sequence, func(event api.OperatorChatEvent) bool {
		return event.Kind == "approval"
	})
	writeDone := untilEvent(
		t,
		chat,
		id,
		proposal.Sequence,
		func(event api.OperatorChatEvent) bool { return event.Kind == "done" },
	)
	if !reflect.DeepEqual(available, []string{"approved_command"}) || proposal.Target != "Alpha" ||
		proposal.Command != "df -h /" ||
		executions.Load() != 0 {
		t.Fatalf("unexpected approval: %#v, executions=%d", proposal, executions.Load())
	}
	for range 2 {
		if err := chat.Decide(t.Context(), "session", id, proposal.ApprovalID, true); err != nil {
			t.Fatal(err)
		}
	}
	untilEvent(t, chat, id, writeDone.Sequence, func(event api.OperatorChatEvent) bool {
		return event.Kind == "tool_result" && event.ApprovalID == proposal.ApprovalID && event.Status == "completed"
	})
	if executions.Load() != 1 {
		t.Fatalf("expected exactly one tool execution, got %d", executions.Load())
	}
}

func TestPendingApprovalFailsClosedAfterGrantOrTargetChanges(t *testing.T) {
	for _, change := range []string{"scope narrowed", "target generation changed"} {
		t.Run(change, func(t *testing.T) {
			var executions atomic.Int32
			var generation atomic.Uint64
			generation.Store(1)
			model := func(_ context.Context, request operatorchatmodel.Request, _ func(string) error) (operatorchatmodel.Result, error) {
				if request.Messages[len(request.Messages)-1].Role == "tool" {
					return operatorchatmodel.Result{Text: "Awaiting approval."}, nil
				}
				return operatorchatmodel.Result{ToolCalls: []operatorchatmodel.ToolCall{{
					ID: "call_1", Name: "approved_command", Arguments: json.RawMessage(`{"host":"alpha"}`),
				}}}, nil
			}
			tool := Tool{
				Tool: operatorchatmodel.Tool{Name: "approved_command"}, Host: true, Writes: true,
				Plan: func(_ context.Context, _ Authority, input json.RawMessage) (Action, error) {
					return Action{
						HostID: "alpha", Target: "Alpha", Revision: strconv.FormatUint(generation.Load(), 10),
						Command: "df -h /", Input: input,
					}, nil
				},
				Execute: func(context.Context, Authority, Action, string) (Outcome, error) {
					executions.Add(1)
					return Outcome{}, nil
				},
			}
			chat, _, id := testSession(t, model, []Tool{tool})
			ctx := t.Context()
			if _, err := chat.SetAccess(ctx, "session", id, "grant-write-scope", api.OperatorChatAccess{
				Mode: ReadWrite, Hosts: Agents, AgentIDs: []string{"alpha"},
			}); err != nil {
				t.Fatal(err)
			}
			if err := chat.Send(ctx, "session", id, "propose-disk-check", api.OperatorChatMessage{Text: "Inspect disk"}); err != nil {
				t.Fatal(err)
			}
			proposal := untilEvent(
				t,
				chat,
				id,
				0,
				func(event api.OperatorChatEvent) bool { return event.Kind == "approval" },
			)
			done := untilEvent(
				t,
				chat,
				id,
				proposal.Sequence,
				func(event api.OperatorChatEvent) bool { return event.Kind == "done" },
			)
			if change == "scope narrowed" {
				if _, err := chat.SetAccess(ctx, "session", id, "restore-read-only", api.OperatorChatAccess{
					Mode: ReadOnly, Hosts: Agents,
				}); err != nil {
					t.Fatal(err)
				}
				err := chat.Decide(ctx, "session", id, proposal.ApprovalID, true)
				if kind, ok := errs.KindOf(err); !ok || kind != errs.KindStateConflict {
					t.Fatalf("expected revoked approval conflict, got %v", err)
				}
			} else {
				generation.Store(2)
				if err := chat.Decide(ctx, "session", id, proposal.ApprovalID, true); err != nil {
					t.Fatal(err)
				}
				result := untilEvent(t, chat, id, done.Sequence, func(event api.OperatorChatEvent) bool {
					return event.Kind == "tool_result" && event.ApprovalID == proposal.ApprovalID
				})
				if result.Status != "failed" {
					t.Fatalf("expected stale approval to fail, got %+v", result)
				}
			}
			if executions.Load() != 0 {
				t.Fatal("an invalid approval triggered execution")
			}
		})
	}
}

// CHAT-02. Narrowing a host grant cancels an active tool and excludes its
// output and old conversation from future provider-bound context.
func TestScopeChangeDiscardsLateContext(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	requests := make(chan operatorchatmodel.Request, 4)
	fake := func(_ context.Context, request operatorchatmodel.Request, emit func(string) error) (operatorchatmodel.Result, error) {
		requests <- request
		if request.Messages[len(request.Messages)-1].Text == "inspect private host" {
			return operatorchatmodel.Result{ToolCalls: []operatorchatmodel.ToolCall{{
				ID: "call_1", Name: "inspect_host", Arguments: json.RawMessage(`{"host":"alpha"}`),
			}}}, nil
		}
		return operatorchatmodel.Result{Text: "ready"}, emit("ready")
	}
	tool := Tool{
		Tool: operatorchatmodel.Tool{Name: "inspect_host"}, Host: true,
		Plan: func(_ context.Context, actor Authority, _ json.RawMessage) (Action, error) {
			if len(actor.Hosts) != 1 || actor.Hosts[0].ID != "alpha" {
				t.Error("tool planning saw hosts outside the grant")
			}
			return Action{HostID: "alpha", Target: "Alpha"}, nil
		},
		Execute: func(context.Context, Authority, Action, string) (Outcome, error) {
			close(started)
			<-release
			return Outcome{Text: "late restricted diagnostic"}, nil
		},
	}
	chat, _, id := testSession(t, fake, []Tool{tool})
	if err := chat.Send(t.Context(), "session", id, "private-turn-key", api.OperatorChatMessage{Text: "inspect private host"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("host inspection did not start")
	}
	first := <-requests
	if !strings.Contains(first.Instructions, "alpha") || strings.Contains(first.Instructions, "beta") {
		t.Fatal("provider received host IDs outside the selected grant")
	}
	if _, err := chat.SetAccess(t.Context(), "session", id, "update-test-scope", api.OperatorChatAccess{Mode: ReadOnly, Hosts: Agents}); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := chat.Send(t.Context(), "session", id, "narrowed-turn-key", api.OperatorChatMessage{Text: "show documentation"}); err != nil {
		t.Fatal(err)
	}
	untilEvent(t, chat, id, 0, func(event api.OperatorChatEvent) bool { return event.Kind == "done" })
	next := <-requests
	if len(next.Tools) != 0 || len(next.Messages) != 1 || next.Messages[0].Text != "show documentation" ||
		strings.Contains(next.Instructions, "alpha") {
		t.Fatal("narrowed provider request contained stale host context")
	}
	events, _, err := chat.Events(t.Context(), "session", id, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if strings.Contains(event.Text, "late restricted diagnostic") {
			t.Fatal("late result escaped the revoked turn")
		}
	}
}

func TestReadOnlyTurnRejectsProviderWriteAndUnselectedHost(t *testing.T) {
	requests := make(chan operatorchatmodel.Request, 2)
	model := func(_ context.Context, request operatorchatmodel.Request, _ func(string) error) (operatorchatmodel.Result, error) {
		requests <- request
		if request.Messages[len(request.Messages)-1].Role == "tool" {
			return operatorchatmodel.Result{Text: "Both calls were denied."}, nil
		}
		return operatorchatmodel.Result{ToolCalls: []operatorchatmodel.ToolCall{
			{ID: "write", Name: "change_service", Arguments: json.RawMessage(`{}`)},
			{ID: "read", Name: "inspect_host", Arguments: json.RawMessage(`{"host":"beta"}`)},
		}}, nil
	}
	var executed atomic.Int32
	execute := func(context.Context, Authority, Action, string) (Outcome, error) {
		executed.Add(1)
		return Outcome{Text: "restricted output"}, nil
	}
	chat, _, id := testSession(t, model, []Tool{
		{
			Tool: operatorchatmodel.Tool{Name: "change_service"}, Writes: true,
			Plan: func(context.Context, Authority, json.RawMessage) (Action, error) {
				t.Error("a read-only turn reached write planning")
				return Action{}, nil
			},
			Execute: execute,
		},
		{
			Tool: operatorchatmodel.Tool{Name: "inspect_host"}, Host: true,
			Plan: func(context.Context, Authority, json.RawMessage) (Action, error) {
				return Action{HostID: "beta", Target: "Beta"}, nil
			},
			Execute: execute,
		},
	})
	if err := chat.Send(t.Context(), "session", id, "unauthorized-calls", api.OperatorChatMessage{Text: "Inspect the selected Agent"}); err != nil {
		t.Fatal(err)
	}
	untilEvent(t, chat, id, 0, func(event api.OperatorChatEvent) bool { return event.Kind == "done" })
	first, next := <-requests, <-requests
	if len(first.Tools) != 1 || first.Tools[0].Name != "inspect_host" || strings.Contains(first.Instructions, "beta") {
		t.Fatal("an ungranted tool or host reached the provider")
	}
	results := next.Messages[len(next.Messages)-1].ToolResults
	if executed.Load() != 0 || !reflect.DeepEqual(results, []operatorchatmodel.ToolResult{
		{CallID: "write", Output: "this tool is unavailable in the current access mode"},
		{CallID: "read", Output: "the target is outside the current access grant"},
	}) {
		t.Fatalf("expected both calls to be denied without execution, got %+v", results)
	}
}

func TestDisconnectCancelsTurnAndFencesConcurrentMessages(t *testing.T) {
	modelStarted, cancelled := make(chan struct{}), make(chan struct{})
	model := func(ctx context.Context, _ operatorchatmodel.Request, _ func(string) error) (operatorchatmodel.Result, error) {
		close(modelStarted)
		<-ctx.Done()
		close(cancelled)
		return operatorchatmodel.Result{}, ctx.Err()
	}
	chat, _, id := testSession(t, model, nil)
	connection := blockingConnectionDelete{started: make(chan struct{}), release: make(chan struct{})}
	chat.connections = connection
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	wait := func(signal <-chan struct{}, label string) {
		t.Helper()
		select {
		case <-signal:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", label)
		}
	}
	if err := chat.Send(ctx, "session", id, "start-before-disconnect", api.OperatorChatMessage{Text: "Inspect the Agent"}); err != nil {
		t.Fatal(err)
	}
	wait(modelStarted, "model stream")
	disconnected := make(chan error, 1)
	go func() { disconnected <- chat.Disconnect(ctx, "operator", "connection") }()
	wait(connection.started, "connection deletion")
	wait(cancelled, "model cancellation")

	assertConflict := func(err error) {
		t.Helper()
		if kind, ok := errs.KindOf(err); !ok || kind != errs.KindStateConflict {
			t.Fatalf("expected the disconnected connection to reject work, got %v", err)
		}
	}
	assertConflict(
		chat.Send(ctx, "session", id, "send-during-disconnect", api.OperatorChatMessage{Text: "New message"}),
	)
	_, err := chat.Create(ctx, "session", "create-during-disconnect", api.OperatorChatCreateSession{
		ConnectionID:       "connection",
		OperatorChatAccess: api.OperatorChatAccess{Mode: ReadOnly, Hosts: Agents},
	})
	assertConflict(err)
	close(connection.release)
	if err := <-disconnected; err != nil {
		t.Fatal(err)
	}
	assertConflict(chat.Send(ctx, "session", id, "send-after-disconnect", api.OperatorChatMessage{Text: "New message"}))
}
