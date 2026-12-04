package operatorchat

import (
	"context"
	"reflect"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/operatorchathistory"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type testHistoryRow struct {
	conversation operatorchathistory.Conversation
	messages     []operatorchathistory.Message
}

type testHistory map[string]testHistoryRow

func (store testHistory) Create(_ context.Context, saved operatorchathistory.Conversation) error {
	store[saved.ID] = testHistoryRow{conversation: saved}
	return nil
}

func (store testHistory) List(
	_ context.Context, owner string, offset, limit int,
) ([]operatorchathistory.Conversation, error) {
	var rows []operatorchathistory.Conversation
	for _, row := range store {
		if row.conversation.Owner == owner {
			rows = append(rows, row.conversation)
		}
	}
	start := min(offset, len(rows))
	return rows[start:min(start+limit, len(rows))], nil
}

func (store testHistory) Load(
	_ context.Context, owner, id string,
) (operatorchathistory.Conversation, []operatorchathistory.Message, error) {
	row, found := store[id]
	if !found || row.conversation.Owner != owner {
		return operatorchathistory.Conversation{}, nil, errs.New(
			errs.KindRequestNotFound,
			"conversation is unavailable",
		)
	}
	return row.conversation, slices.Clone(row.messages), nil
}

func (store testHistory) Append(
	_ context.Context, owner, id string, message operatorchathistory.Message,
) (bool, error) {
	row, found := store[id]
	if !found || row.conversation.Owner != owner {
		return false, errs.New(errs.KindRequestNotFound, "conversation is unavailable")
	}
	for _, prior := range row.messages {
		if prior.Key != message.Key {
			continue
		}
		if prior.Role != message.Role || prior.Text != message.Text || prior.TaskID != message.TaskID {
			return false, errs.New(errs.KindStateConflict, "message key mismatch")
		}
		return false, nil
	}
	row.messages = append(row.messages, message)
	store[id] = row
	return true, nil
}

func (store testHistory) Delete(_ context.Context, owner, id string) error {
	if row := store[id]; row.conversation.Owner == owner {
		delete(store, id)
	}
	return nil
}

func TestSavedConversationResumesWithoutRestoringAuthorityOrProviderContext(t *testing.T) {
	const question, answer = "Inspect the original private scope", "Prior answer"
	var requests []operatorchatmodel.Request
	model := testModel(func(
		_ context.Context, request operatorchatmodel.Request, emit func(string) error,
	) (operatorchatmodel.Result, error) {
		requests = append(requests, request)
		return operatorchatmodel.Result{Text: answer}, emit(answer)
	})
	chat, auth, _ := testSession(t, model, nil)
	store := testHistory{}
	chat.AttachHistory(store)
	ctx := t.Context()
	initial, err := chat.Create(ctx, "session", "create-with-history", api.OperatorChatCreateSession{
		ConnectionID: "connection",
		OperatorChatAccess: api.OperatorChatAccess{
			Mode: ReadOnly, Hosts: Agents, AgentIDs: []string{"alpha"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := chat.SetAccess(ctx, "session", initial.ID, "set-write-access", api.OperatorChatAccess{
		Mode: ReadWrite, Hosts: Control,
	}); err != nil {
		t.Fatal(err)
	}
	if err := chat.Send(ctx, "session", initial.ID, "send-history-message", api.OperatorChatMessage{Text: question}); err != nil {
		t.Fatal(err)
	}
	untilEvent(t, chat, initial.ID, 0, func(event api.OperatorChatEvent) bool { return event.Kind == "done" })
	if live, err := chat.OpenHistory(ctx, "session", initial.ID); err != nil ||
		live.Mode != ReadWrite || live.StreamID != initial.StreamID {
		t.Fatalf("opening an active session changed its existing grant: %+v, %v", live, err)
	}

	restarted := New(auth, testConnections{}, model, testKnowledge{}, nil)
	restarted.AttachHistory(store)
	saved, err := restarted.History(ctx, "session", 0, 25)
	if err != nil || len(saved) != 1 || saved[0].ID != initial.ID || saved[0].ConnectionID != initial.ConnectionID ||
		saved[0].Model != initial.Model {
		t.Fatalf("history did not retain the exact conversation: %+v, %v", saved, err)
	}
	reopened, err := restarted.OpenHistory(ctx, "session", initial.ID)
	if err != nil || reopened.ID != initial.ID || reopened.StreamID == initial.StreamID ||
		reopened.Mode != ReadOnly || reopened.Hosts != Agents ||
		len(reopened.AgentIDs) != 0 {
		t.Fatalf("reopened conversation restored its old grant or lost its identity: %+v, %v", reopened, err)
	}
	if _, _, err := restarted.Events(ctx, "session", reopened.ID, initial.StreamID, 1); err == nil {
		t.Fatal("resumed an older stream at a cursor also present in the rebuilt timeline")
	} else if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
		t.Fatalf("replaced stream returned %v", err)
	}
	replay, _, err := restarted.Events(ctx, "session", reopened.ID, reopened.StreamID, 0)
	if err != nil || !reflect.DeepEqual(replay, []api.OperatorChatEvent{
		{Sequence: 1, Kind: "user", Text: question},
		{Sequence: 2, Kind: "text", Text: answer},
		{Sequence: 3, Kind: "done"},
	}) {
		t.Fatalf("restored transcript included other events or lost dialogue: %+v, %v", replay, err)
	}
	if err := restarted.Send(ctx, "session", reopened.ID, "send-history-message", api.OperatorChatMessage{Text: question}); err != nil {
		t.Fatal(err)
	}
	if err := restarted.Send(ctx, "session", reopened.ID, "send-history-message", api.OperatorChatMessage{Text: "different intent"}); err == nil {
		t.Fatal("accepted a different message with a previously persisted key")
	}
	const next = "Continue with fresh context"
	if err := restarted.Send(ctx, "session", reopened.ID, "send-fresh-message", api.OperatorChatMessage{Text: next}); err != nil {
		t.Fatal(err)
	}
	untilEvent(t, restarted, reopened.ID, 3, func(event api.OperatorChatEvent) bool { return event.Kind == "done" })
	if len(requests) != 2 || !reflect.DeepEqual(requests[1].Messages, []operatorchatmodel.Message{
		{Role: "user", Text: next},
	}) {
		t.Fatal("a retry or archived transcript entered provider context")
	}

	owner := auth.authority.Load()
	auth.authority.Store(&Authority{OperatorID: "different-browser", Revision: "current"})
	if err := restarted.Delete(ctx, "another-session", reopened.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.OpenHistory(ctx, "another-session", reopened.ID); err == nil {
		t.Fatal("a different browser opened a saved conversation")
	}
	auth.authority.Store(owner)
	if _, err := restarted.OpenHistory(ctx, "session", reopened.ID); err != nil {
		t.Fatalf("a different browser deleted the saved conversation: %v", err)
	}
	if err := restarted.Delete(ctx, "session", reopened.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.OpenHistory(ctx, "session", reopened.ID); err == nil {
		t.Fatal("deletion left a conversation that could be reopened")
	}
}

func TestFullSavedTranscriptRetainsEveryMessageAndEndsIdle(t *testing.T) {
	chat, _, _ := testSession(t, nil, nil)
	messages := make([]operatorchathistory.Message, operatorchathistory.MaxMessages)
	for idx := range messages {
		messages[idx] = operatorchathistory.Message{Role: "user", Text: "unanswered"}
	}
	messages[0].Text = "oldest retained message"
	const id = "saved-example"
	chat.AttachHistory(testHistory{
		id: {
			conversation: operatorchathistory.Conversation{
				ID:           id,
				Owner:        "operator",
				ConnectionID: "connection",
				Model:        "fixture",
			},
			messages: messages,
		},
	})
	if _, err := chat.OpenHistory(t.Context(), "session", id); err != nil {
		t.Fatal(err)
	}
	events, _, err := chat.Events(t.Context(), "session", id, "", 0)
	if err != nil || len(events) != len(messages)+1 {
		t.Fatalf("restore trimmed the transcript to %d events: %v", len(events), err)
	}
	if events[0].Sequence != 1 || events[0].Text != messages[0].Text ||
		events[len(events)-1].Kind != "done" || events[len(events)-2].Text != "unanswered" {
		t.Fatal("restored transcript lost its first message or never ended its last unanswered turn")
	}
}
