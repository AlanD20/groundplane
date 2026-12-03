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
	restarted.AttachTaskCandidates(&candidateFixture{
		owner: "operator", chat: opened.ID, rows: []operatorchathistory.TaskCandidate{
			candidate, unpublished, mismatched,
		},
	}, func(_ context.Context, id string) (workexecution.Task, error) {
		if task, ok := tasks[id]; ok {
			return task, nil
		}
		return workexecution.Task{}, errs.New(errs.KindTaskNotFound, "task was not published")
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
	auth.authority.Store(owner)
	view, err := restarted.OpenHistory(ctx, "session", opened.ID)
	if err != nil || view.Mode != ReadOnly || len(view.AgentIDs) != 0 {
		t.Fatalf("restore changed authority: %+v, %v", view, err)
	}
	replay, _, err := restarted.Events(ctx, "session", opened.ID, 0)
	if err != nil || len(replay) != 2 || replay[0].Kind != "tool_result" ||
		replay[0].TaskID != candidate.TaskID || replay[0].ApprovalID != candidate.ApprovalID || replay[1].Kind != "done" {
		t.Fatalf("expected one inert accepted Task link and an idle chat: %+v, %v", replay, err)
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
	added, _, err := restarted.Events(ctx, "session", opened.ID, replay[1].Sequence)
	if err != nil || len(added) != 1 || added[0].TaskID != unpublished.TaskID {
		t.Fatalf("retry should surface the newly visible Task exactly once: %+v, %v", added, err)
	}
}
