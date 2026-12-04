package operatorchat

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/controllerlocalstore"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestTaskAttachmentFencesProviderContextAndSurvivesMessageReplay(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "controller.sqlite")
	store, err := controllerlocalstore.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	allowedTenant, otherTenant := ids.New(ids.KindTenant), ids.New(ids.KindTenant)
	allowedTask := workexecution.Task{ID: ids.New(ids.KindTask), Scope: workexecution.Scope{TenantID: allowedTenant}}
	otherTask := workexecution.Task{ID: ids.New(ids.KindTask), Scope: workexecution.Scope{TenantID: otherTenant}}
	lookup := func(_ context.Context, selected []string) ([]workexecution.Task, error) {
		for _, task := range []workexecution.Task{allowedTask, otherTask} {
			if len(selected) == 1 && selected[0] == task.ID {
				return []workexecution.Task{task}, nil
			}
		}
		return nil, nil
	}
	auth := &testAuthorization{}
	auth.authority.Store(&Authority{OperatorID: "operator", Revision: "named", TenantIDs: []string{allowedTenant}})
	requests := make(chan operatorchatmodel.Request, 4)
	model := testModel(
		func(_ context.Context, request operatorchatmodel.Request, _ func(string) error) (operatorchatmodel.Result, error) {
			requests <- request
			return operatorchatmodel.Result{Text: "Checked."}, nil
		},
	)
	chat := New(auth, testConnections{}, model, testKnowledge{}, nil)
	chat.AttachHistory(store)
	chat.AttachTaskCandidates(store, lookup)
	created, err := chat.Create(ctx, "session", "create-task-handoff", api.OperatorChatCreateSession{
		ConnectionID:       "connection",
		OperatorChatAccess: api.OperatorChatAccess{Mode: ReadOnly, Hosts: Agents},
	})
	if err != nil {
		t.Fatal(err)
	}
	const key, question = "send-attachment-allowed", "How did this Task finish?"
	message := api.OperatorChatMessage{Text: question, TaskID: allowedTask.ID}
	if err := chat.Send(ctx, "session", created.ID, key, message); err != nil {
		t.Fatal(err)
	}
	done := untilEvent(t, chat, created.ID, 0, func(event api.OperatorChatEvent) bool { return event.Kind == "done" })
	select {
	case request := <-requests:
		if !strings.Contains(request.Instructions, allowedTask.ID) ||
			strings.Contains(request.Instructions, otherTask.ID) || request.Messages[0].Text != question {
			t.Fatalf("provider did not receive the exact authorized attachment: %+v", request)
		}
	default:
		t.Fatal("authorized message did not reach provider")
	}
	if err := chat.Send(ctx, "session", created.ID, key, message); err != nil {
		t.Fatal(err)
	}
	changed := api.OperatorChatMessage{Text: question, TaskID: otherTask.ID}
	err = chat.Send(ctx, "session", created.ID, key, changed)
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
		t.Fatalf("same key with a different attachment = %v", err)
	}
	if err := chat.Send(ctx, "session", created.ID, "send-attachment-denied", changed); err != nil {
		t.Fatal(err)
	}
	denied := untilEvent(t, chat, created.ID, done.Sequence, func(event api.OperatorChatEvent) bool {
		return event.Kind == "error" || event.Kind == "done"
	})
	if denied.Kind != "error" || denied.Text != "The attached Task is unavailable or outside your access." ||
		len(requests) != 0 {
		t.Fatalf("out-of-scope attachment reached the provider or lacked a denial: %+v", denied)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := controllerlocalstore.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	restarted := New(auth, testConnections{}, model, testKnowledge{}, nil)
	restarted.AttachHistory(reopened)
	restarted.AttachTaskCandidates(reopened, lookup)
	if _, err := restarted.OpenHistory(ctx, "session", created.ID); err != nil {
		t.Fatal(err)
	}
	events, _, err := restarted.Events(ctx, "session", created.ID, "", 0)
	if err != nil || len(events) == 0 || events[0].Kind != "user" || events[0].TaskID != allowedTask.ID {
		t.Fatalf("Task attachment was lost when reopening the saved conversation: %+v %v", events, err)
	}
	if err := restarted.Send(ctx, "session", created.ID, key, message); err != nil {
		t.Fatal(err)
	}
	err = restarted.Send(ctx, "session", created.ID, key, api.OperatorChatMessage{Text: question})
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
		t.Fatalf("replayed key accepted a removed attachment: %v", err)
	}
	afterReplay, _, err := restarted.Events(ctx, "session", created.ID, "", 0)
	if err != nil || len(afterReplay) != len(events) {
		t.Fatalf("replay queued another turn: %+v %v", afterReplay, err)
	}
}
