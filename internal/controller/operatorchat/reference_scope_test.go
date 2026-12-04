package operatorchat

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/infra/operatorchatknowledge"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestConsoleReferenceChangeFencesGuidanceAndDropsProviderHistory(t *testing.T) {
	const consoleText = "Console menu marker from the original build"
	const cliText = "CLI command marker from the running Controller"
	var matching atomic.Bool
	matching.Store(true)
	reference, err := operatorchatknowledge.New(fstest.MapFS{
		"console-ux.md": {Data: []byte("# Navigation\n" + consoleText)},
	}, "fixture", matching.Load)
	if err != nil {
		t.Fatal(err)
	}
	reference.AddCLI("# Commands\n" + cliText)
	if topics := reference.Search("Console menu marker"); len(topics) == 0 || topics[0].Path != "console-ux.md" {
		t.Fatal("matching Console guidance was unavailable")
	}
	requests := make(chan operatorchatmodel.Request, 5)
	paused, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	model := testModel(func(
		ctx context.Context, request operatorchatmodel.Request, emit func(string) error,
	) (operatorchatmodel.Result, error) {
		requests <- request
		switch request.Messages[len(request.Messages)-1].Text {
		case "Show current navigation":
			return operatorchatmodel.Result{Text: consoleText}, emit(consoleText)
		case "Wait for Console verification":
			close(paused)
			select {
			case <-ctx.Done():
				return operatorchatmodel.Result{}, ctx.Err()
			case <-release:
				return operatorchatmodel.Result{Text: consoleText}, emit(consoleText)
			}
		case "Check for stale guidance":
			return operatorchatmodel.Result{ToolCalls: []operatorchatmodel.ToolCall{
				{
					ID: "old-guide", Name: "read_groundplane_reference",
					Arguments: json.RawMessage(`{"path":"console-ux.md","heading":"Navigation","offset":0}`),
				},
				{
					ID: "current-cli", Name: "read_groundplane_reference",
					Arguments: json.RawMessage(`{"path":"cli-reference","heading":"Commands","offset":0}`),
				},
			}}, nil
		default:
			return operatorchatmodel.Result{Text: "Checked."}, emit("Checked.")
		}
	})
	chat, _, id := testSession(t, model, BuiltinTools(reference, referenceTestHostDiagnostics{}))
	chat.knowledge = reference
	if err := chat.Send(t.Context(), "session", id, "send-with-matching-reference", api.OperatorChatMessage{
		Text: "Show current navigation",
	}); err != nil {
		t.Fatal(err)
	}
	finished := untilEvent(t, chat, id, 0, func(event api.OperatorChatEvent) bool { return event.Kind == "done" })
	first := <-requests
	if !strings.Contains(first.Instructions, "matches the active bundle") {
		t.Fatal("provider did not receive the matching-reference state")
	}

	if err := chat.Send(t.Context(), "session", id, "send-before-console-change", api.OperatorChatMessage{
		Text: "Wait for Console verification",
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-paused:
	case <-time.After(2 * time.Second):
		t.Fatal("provider did not begin its second turn")
	}
	<-requests
	matching.Store(false)
	release <- struct{}{}
	failed := untilEvent(t, chat, id, finished.Sequence, func(event api.OperatorChatEvent) bool {
		return event.Kind == "error" || event.Kind == "done"
	})
	if failed.Kind != "error" || !strings.Contains(failed.Text, "The active Console changed") {
		t.Fatal("the late response was accepted after Console guidance became unverified")
	}
	events, _, err := chat.Events(t.Context(), "session", id, "", finished.Sequence)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Kind == "text" && strings.Contains(event.Text, consoleText) {
			t.Fatal("a late Console response was shown after the running release changed")
		}
	}
	for _, topic := range reference.Search("Console menu marker") {
		if topic.Path == "console-ux.md" {
			t.Fatal("reference search returned a mismatched Console guide")
		}
	}
	if err := chat.Send(t.Context(), "session", id, "send-after-console-change", api.OperatorChatMessage{
		Text: "Check for stale guidance",
	}); err != nil {
		t.Fatal(err)
	}
	untilEvent(t, chat, id, failed.Sequence, func(event api.OperatorChatEvent) bool { return event.Kind == "done" })
	next, answered := <-requests, <-requests
	if len(next.Messages) != 1 || !strings.Contains(next.Instructions, "could not be matched") {
		t.Fatal("provider request reused earlier guidance or lost the reference restriction")
	}
	results := answered.Messages[len(answered.Messages)-1].ToolResults
	if len(results) != 2 || strings.Contains(results[0].Output, consoleText) ||
		!strings.Contains(results[1].Output, cliText) {
		t.Fatal("reference lookup exposed stale Console guidance or blocked matching CLI context")
	}
}

type referenceTestHostDiagnostics struct{}

func (referenceTestHostDiagnostics) Status(context.Context, Host) (string, error)   { return "", nil }
func (referenceTestHostDiagnostics) RootDisk(context.Context, Host) (string, error) { return "", nil }
