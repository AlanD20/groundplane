package operatorchat

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchathistory"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type candidateFixture struct {
	owner, chat string
	rows        []operatorchathistory.TaskCandidate
}

func (store *candidateFixture) RecordTaskCandidate(
	_ context.Context, _, _ string, _ operatorchathistory.TaskCandidate,
) error {
	return errs.New(errs.KindInternal, "restore cannot attempt publication")
}

func (store *candidateFixture) FindTaskCandidate(
	ctx context.Context, owner, chat, approval string,
) (operatorchathistory.TaskCandidate, bool, error) {
	rows, _ := store.ListTaskCandidates(ctx, owner, chat)
	for _, row := range rows {
		if row.ApprovalID == approval {
			return row, true, nil
		}
	}
	return operatorchathistory.TaskCandidate{}, false, nil
}

func (store *candidateFixture) ListTaskCandidates(
	_ context.Context, owner, chat string,
) ([]operatorchathistory.TaskCandidate, error) {
	if owner == store.owner && chat == store.chat {
		return store.rows, nil
	}
	return nil, nil
}

func TestRestartRecoversOnlyPublishedTaskWithoutReapproving(t *testing.T) {
	ctx := t.Context()
	model := testModel(
		func(context.Context, operatorchatmodel.Request, func(string) error) (operatorchatmodel.Result, error) {
			t.Error("restoring an approval must not invoke inference")
			return operatorchatmodel.Result{}, nil
		},
	)
	chat, auth, _ := testSession(t, model, nil)
	history := testHistory{}
	chat.AttachHistory(history)
	opened, err := chat.Create(ctx, "session", "create-task-recovery", api.OperatorChatCreateSession{
		ConnectionID:       "connection",
		OperatorChatAccess: api.OperatorChatAccess{Mode: ReadOnly, Hosts: Agents},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := chat.now()
	if _, err := history.Append(
		ctx, "operator", opened.ID,
		operatorchathistory.Message{Key: "user:deploy", Role: "user", Text: "Deploy the reviewed image", CreatedAt: now},
	); err != nil {
		t.Fatal(err)
	}
	candidate := operatorchathistory.TaskCandidate{
		ApprovalID: ids.NewULID(), TaskID: "task_" + ids.NewULID(), Tool: "deploy_service",
		Action: workexecution.ActionDeploy, TargetID: "svc_" + ids.NewULID(), CreatedAt: now,
		Scope: workexecution.Scope{TenantID: "tnt_" + ids.NewULID()},
	}
	unpublished := candidate
	unpublished.ApprovalID, unpublished.TaskID = ids.NewULID(), "task_"+ids.NewULID()
	mismatched := candidate
	mismatched.ApprovalID, mismatched.TaskID = ids.NewULID(), "task_"+ids.NewULID()
	tasks := map[string]workexecution.Task{
		candidate.TaskID: {
			ID: candidate.TaskID, Actor: workexecution.OperatorActor, Action: candidate.Action,
			Scope: candidate.Scope, TargetID: candidate.TargetID, CreatedAt: now,
		},
		mismatched.TaskID: {
			ID: mismatched.TaskID, Actor: workexecution.OperatorActor, Action: workexecution.ActionRemove,
			Scope: candidate.Scope, TargetID: candidate.TargetID, CreatedAt: now,
		},
	}
	restarted := New(auth, testConnections{}, model, testKnowledge{}, nil)
	restarted.AttachHistory(history)
	lookupUnavailable := false
	lastBatchSize := 0
	restarted.AttachTaskCandidates(&candidateFixture{
		owner: "operator", chat: opened.ID, rows: []operatorchathistory.TaskCandidate{
			candidate, unpublished, mismatched,
		},
	}, func(_ context.Context, ids []string) ([]workexecution.Task, error) {
		lastBatchSize = len(ids)
		if lookupUnavailable {
			return nil, errs.New(errs.KindStorageUnavailable, "temporary Task read failure")
		}
		result := make([]workexecution.Task, 0, len(ids))
		for _, id := range ids {
			if task, ok := tasks[id]; ok {
				result = append(result, task)
			}
		}
		return result, nil
	})

	// A repeated approval may arrive before the browser reopens the chat.
	if err := restarted.Decide(ctx, "session", opened.ID, candidate.ApprovalID, true); err != nil {
		t.Fatal(err)
	}
	if err := restarted.Decide(ctx, "session", opened.ID, candidate.ApprovalID, false); err == nil {
		t.Fatal("an accepted decision was allowed to change")
	}
	for _, receipt := range []operatorchathistory.TaskCandidate{unpublished, mismatched} {
		if err := restarted.Decide(ctx, "session", opened.ID, receipt.ApprovalID, true); err == nil {
			t.Fatal("a staged or mismatched task was acknowledged")
		}
	}
	owner := auth.authority.Load()
	auth.authority.Store(&Authority{OperatorID: "different-browser", Revision: "current"})
	if err := restarted.Decide(ctx, "another-session", opened.ID, candidate.ApprovalID, true); err == nil {
		t.Fatal("a different browser used an archived approval")
	}
	restricted := *owner
	restricted.TenantIDs = []string{"tnt_" + ids.NewULID()}
	auth.authority.Store(&restricted)
	if err := restarted.Decide(ctx, "session", opened.ID, candidate.ApprovalID, true); err == nil {
		t.Fatal("an archived approval disclosed a Task outside the current Tenant grant")
	}
	auth.authority.Store(owner)
	lookupUnavailable = true
	view, err := restarted.OpenHistory(ctx, "session", opened.ID)
	if err != nil || view.Mode != ReadOnly || len(view.AgentIDs) != 0 {
		t.Fatalf("restore changed authority: %+v, %v", view, err)
	}
	replay, _, err := restarted.Events(ctx, "session", opened.ID, "", 0)
	if err != nil || len(replay) != 3 || replay[0].Text != "Deploy the reviewed image" ||
		replay[1].Kind != "error" || replay[2].Kind != "done" {
		t.Fatalf("Task lookup failure hid the saved transcript or attached a Task: %+v, %v", replay, err)
	}
	lookupUnavailable = false
	if _, err := restarted.OpenHistory(ctx, "session", opened.ID); err != nil {
		t.Fatal(err)
	}
	restored, _, err := restarted.Events(ctx, "session", opened.ID, "", replay[2].Sequence)
	if err != nil || lastBatchSize != 3 || len(restored) != 1 || restored[0].Kind != "tool_result" ||
		restored[0].TaskID != candidate.TaskID || restored[0].ApprovalID != candidate.ApprovalID {
		t.Fatalf("expected one inert accepted Task link from the batched retry: %+v, %v", restored, err)
	}
	// The native transaction may become visible after the initial restore.
	tasks[unpublished.TaskID] = workexecution.Task{
		ID: unpublished.TaskID, Actor: workexecution.OperatorActor, Action: unpublished.Action,
		Scope: unpublished.Scope, TargetID: unpublished.TargetID, CreatedAt: now,
	}
	for range 2 {
		if err := restarted.Decide(ctx, "session", opened.ID, unpublished.ApprovalID, true); err != nil {
			t.Fatal(err)
		}
	}
	added, _, err := restarted.Events(ctx, "session", opened.ID, "", restored[0].Sequence)
	if err != nil || len(added) != 1 || added[0].TaskID != unpublished.TaskID {
		t.Fatalf("retry should surface the newly visible Task exactly once: %+v, %v", added, err)
	}
}
