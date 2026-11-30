package gitreleaserestoration

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestCompensationInputBindsBothReceipts(t *testing.T) {
	ref := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	now := time.Now().UTC()
	sourceFinished := now.Add(time.Second)
	edgeStarted, edgeFinished := now.Add(2*time.Second), now.Add(3*time.Second)
	taskID := ids.New(ids.KindTask)
	source := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: taskID, WorkItemID: ids.New(ids.KindWorkItem), Input: ref, Number: 1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction: workexecution.Forward, AssignedAt: now, StartedAt: &now, FinishedAt: &sourceFinished,
		Deadline: now.Add(time.Minute), Outcome: workexecution.Succeeded, Result: &ref,
	}
	edge := source
	edge.ID, edge.WorkItemID = ids.New(ids.KindAttempt), ids.New(ids.KindWorkItem)
	edge.AssignedAt, edge.StartedAt, edge.FinishedAt = edgeStarted, &edgeStarted, &edgeFinished
	edge.Outcome = workexecution.Failed
	sources := etcd.GitReleaseRestorationSources{
		Source:      workqueue.AttemptSnapshot{Attempt: source, Revision: 1},
		EdgeFailure: workqueue.AttemptSnapshot{Attempt: edge, Revision: 2},
	}
	view := workqueue.View{
		Task: workqueue.TaskSnapshot{Task: workexecution.Task{ID: taskID, Intent: ref}},
		Item: workqueue.ItemSnapshot{Item: workexecution.Item{ID: ids.New(ids.KindWorkItem)}},
	}
	_, captured, err := etcd.EncodeGitReleaseRestorationInput(view, sources)
	if err != nil || captured.ID != ref.ID || captured == ref {
		t.Fatalf("compensation used the wrong native plan identity: %+v, %v", captured, err)
	}
	failure := ref
	failure.SHA256 = strings.Repeat("b", 64)
	sources.EdgeFailure.Attempt.Result = &failure
	_, changed, err := etcd.EncodeGitReleaseRestorationInput(view, sources)
	if err != nil || changed.ID != captured.ID || changed.SHA256 == captured.SHA256 {
		t.Fatalf("substituted edge failure did not change compensation authority: %+v, %v", changed, err)
	}
	sources.Source.Attempt.ID = ids.New(ids.KindAttempt)
	_, next, err := etcd.EncodeGitReleaseRestorationInput(view, sources)
	if err != nil || next.ID != captured.ID || next.SHA256 == changed.SHA256 {
		t.Fatalf("substituted forward attempt did not change compensation authority: %+v, %v", next, err)
	}
	sources.EdgeFailure = workqueue.AttemptSnapshot{}
	sources.EdgeNoStart = &releaseexecution.GitRestorationNoStart{
		TaskID: taskID, WorkItemID: edge.WorkItemID, Outcome: workexecution.Failed, Result: failure, SettledAt: edgeFinished,
	}
	_, noStart, err := etcd.EncodeGitReleaseRestorationInput(view, sources)
	if err != nil || noStart.ID != captured.ID || noStart.SHA256 == next.SHA256 {
		t.Fatalf("unstarted edge was not sealed as a distinct cause: %+v, %v", noStart, err)
	}

}

func TestCompensationRequiresItsFirstAssignedHostAndInput(t *testing.T) {
	now := time.Now().UTC()
	host := ids.New(ids.KindHost)
	task := workexecution.Task{
		ID: ids.New(ids.KindTask), Action: workexecution.ActionDeploy, TargetID: ids.New(ids.KindService),
		Scope: workexecution.Scope{
			EnvironmentID: ids.New(ids.KindEnvironment),
		}, CreatedAt: now, Deadline: now.Add(time.Minute),
	}
	placement := workexecution.Placement{Executor: workexecution.Agent, HostID: host}
	item, err := etcd.GitReleaseRestorationWork(task, placement)
	if err != nil {
		t.Fatal(err)
	}
	ref := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	item, err = workexecution.PrepareInput(item, ref, now)
	if err != nil {
		t.Fatal(err)
	}
	identity := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     host,
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	item, attempt, err := workexecution.Assign(
		item,
		identity,
		ids.New(ids.KindAttempt),
		workexecution.Forward,
		now,
		task.Deadline,
	)
	if err != nil || !validAssignment(item, attempt) {
		t.Fatalf("first exact compensation assignment was refused: %v", err)
	}
	foreign := attempt
	foreign.Executor.HostID = ids.New(ids.KindHost)
	if validAssignment(item, foreign) {
		t.Fatal("compensation was accepted from a different Host")
	}
	foreign = attempt
	foreign.Input.SHA256 = strings.Repeat("b", 64)
	if validAssignment(item, foreign) {
		t.Fatal("compensation was accepted for a different input")
	}
	item.ForwardRevoked = true
	if validAssignment(item, attempt) {
		t.Fatal("revoked work retained compensation permission")
	}
}
