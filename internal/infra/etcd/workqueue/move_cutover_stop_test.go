package workqueue

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestMoveCutoverStartAndAbortFenceEachOther(t *testing.T) {
	for _, abortWins := range []bool{true, false} {
		name := "Start first"
		if abortWins {
			name = "Abort first"
		}
		t.Run(name, func(t *testing.T) {
			store := &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}
			request := assignmentFixture(t, store, workexecution.PublicIngress, nil)
			request.Executor.Record.Operations = []workexecution.Operation{workexecution.PublicIngress}
			task := request.Task
			task.Task.Action = workexecution.ActionMove
			task.Task.Scope = workexecution.Scope{
				ProjectID:     ids.New(ids.KindProject),
				EnvironmentID: ids.New(ids.KindEnvironment),
			}
			task.Task.ExpectedItems = 3
			task.Task.Progress = workexecution.Progress{Assigned: 1, Succeeded: 1, Waiting: 1}
			task.Task.UpdatedAt = request.At
			item := request.Item
			item.Item.TargetID = request.Executor.Record.Identity.HostID
			item.Item.Claims = []workexecution.Claim{{HostID: item.Item.TargetID, ScopeID: item.Item.TargetID}}
			assigned, attempt, err := workexecution.Assign(
				item.Item,
				request.Executor.Record.Identity,
				request.AttemptID,
				workexecution.Forward,
				request.At,
				request.Deadline,
			)
			if err != nil {
				t.Fatal(err)
			}
			item.Item = assigned
			for key, encode := range map[string]func() ([]byte, error){
				TaskKey(task.Task.ID):         func() ([]byte, error) { return EncodeTask(task.Task) },
				ItemKey(item.Item.ID):         func() ([]byte, error) { return EncodeItem(item.Item) },
				AttemptKey(attempt.ID):        func() ([]byte, error) { return EncodeAttempt(attempt) },
				ExecutorKey(attempt.Executor): func() ([]byte, error) { return EncodeExecutor(request.Executor.Record) },
			} {
				value, err := encode()
				if err != nil {
					t.Fatal(err)
				}
				store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: 1, Value: value}
			}
			repository, err := NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			at := request.At.Add(time.Second)
			attemptSnapshot := AttemptSnapshot{Attempt: attempt, Revision: 1}
			start, err := PrepareStart(task, item, attemptSnapshot, request.Executor, at)
			if err != nil {
				t.Fatal(err)
			}
			abort, err := PrepareStop(task, workexecution.Cancelled, at)
			if err != nil {
				t.Fatal(err)
			}
			winner, loser := start, abort
			if abortWins {
				winner, loser = abort, start
			}
			result, err := repository.Commit(t.Context(), winner)
			if err != nil || !result.Succeeded {
				t.Fatalf("first transaction did not commit: %v/%v", result.Succeeded, err)
			}
			result, err = repository.Commit(t.Context(), loser)
			if err != nil || result.Succeeded {
				t.Fatalf("racing transaction crossed the Task revision: %v/%v", result.Succeeded, err)
			}
			taskValue := store.values[TaskKey(task.Task.ID)]
			current, err := DecodeTask(taskValue.Value)
			if err != nil {
				t.Fatal(err)
			}
			attemptValue := store.values[AttemptKey(attempt.ID)]
			saved, err := DecodeAttempt(attemptValue.Value)
			if err != nil {
				t.Fatal(err)
			}
			latest := TaskSnapshot{Task: current, Revision: taskValue.ModRevision}
			if abortWins {
				if current.Stop == nil || current.MoveCutover != nil || saved.StartedAt != nil {
					t.Fatal("Abort allowed part of edge Start to commit")
				}
				if _, err := PrepareStart(latest, item, attemptSnapshot, request.Executor, at); err == nil {
					t.Fatal("current Task permits edge Start after Abort")
				}
				return
			}
			if current.Stop != nil || current.MoveCutover == nil || saved.StartedAt == nil ||
				current.MoveCutover.AttemptID != saved.ID || current.MoveCutover.Input != saved.Input {
				t.Fatal("edge Start did not record its exact Task-level cutover fence")
			}
			_, err = PrepareStop(latest, workexecution.Cancelled, at)
			if kind, ok := errs.KindOf(err); !ok || kind != errs.KindTaskNotAbortable {
				t.Fatalf("current Task permits Abort after edge Start: %v", err)
			}
		})
	}
}
