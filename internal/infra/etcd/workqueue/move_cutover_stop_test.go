package workqueue

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestEdgeCutoverStartAndStopFenceEachOther(t *testing.T) {
	for _, action := range []workexecution.Action{workexecution.ActionMove, workexecution.ActionDeploy} {
		t.Run(string(action), func(t *testing.T) { checkEdgeCutoverStartAndStop(t, action) })
	}
}

func checkEdgeCutoverStartAndStop(t *testing.T, action workexecution.Action) {
	t.Helper()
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
			task.Task.Action = action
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
			if action == workexecution.ActionDeploy {
				task.Task.Scope.TenantID = ids.New(ids.KindTenant)
				task.Task.AcceptedIntent = item.Item.Input
				task.Task.After = []string{ids.New(ids.KindTask)}
				task.Task.Progress = workexecution.Progress{Assigned: 1, Succeeded: 2}
				item.Item.ID = workexecution.GitRefreshEdgeWorkID(task.Task)
				item.Item.Dependencies = []string{ids.New(ids.KindWorkItem), ids.New(ids.KindWorkItem)}
			}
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
			if _, err := PrepareStart(task, item, attemptSnapshot, request.Executor, attempt.Deadline); err == nil {
				t.Fatal("edge Start can cross its deadline")
			}
			// AgentStarts joins the owner authorization to Start before acknowledging
			// either boundary. A stale Start must leave the publication ungranted.
			const publication = "/test/edge/publication"
			store.values[publication] = keyvalue.KeyValue{Key: publication, ModRevision: 1, Value: []byte("pending")}
			start.Conditions = append(start.Conditions, keyvalue.Condition{Key: publication, ModRevision: 1})
			start.Mutations = append(start.Mutations, keyvalue.Mutation{
				Type: keyvalue.MutationPut, Key: publication, Value: []byte("authorized"),
			})
			outcome := workexecution.Cancelled
			if action == workexecution.ActionDeploy {
				outcome = workexecution.Superseded
			}
			abort, err := PrepareStop(task, outcome, at)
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
				if current.Stop == nil || current.Stop.Outcome != outcome || current.MoveCutover != nil ||
					current.GitRefreshCutover != nil || saved.StartedAt != nil ||
					string(store.values[publication].Value) != "pending" {
					t.Fatal("Abort allowed part of edge Start to commit")
				}
				if _, err := PrepareStart(latest, item, attemptSnapshot, request.Executor, at); err == nil {
					t.Fatal("current Task permits edge Start after Abort")
				}
				return
			}
			if current.Stop != nil || saved.StartedAt == nil ||
				string(store.values[publication].Value) != "authorized" {
				t.Fatal("edge Start did not record its exact Task-level cutover fence")
			}
			if action == workexecution.ActionMove {
				if grant := current.MoveCutover; grant == nil || grant.AttemptID != saved.ID ||
					grant.Input != saved.Input {
					t.Fatal("Move cutover grant differs from the saved Start")
				}
			} else if grant := current.GitRefreshCutover; grant == nil || grant.WorkItemID != saved.WorkItemID ||
				grant.AttemptID != saved.ID || grant.Input != saved.Input || grant.EdgeHostID != saved.Executor.HostID ||
				!grant.StartedAt.Equal(*saved.StartedAt) {
				t.Fatal("Git ingress cutover grant differs from the saved Start")
			}
			if action == workexecution.ActionDeploy {
				value := store.values[ItemKey(item.Item.ID)]
				running, err := DecodeItem(value.Value)
				if err != nil {
					t.Fatal(err)
				}
				checkGitCutoverRecovery(t, latest.Task, running, saved, request.Executor, value.ModRevision)
			}
			for _, stopped := range []workexecution.Outcome{workexecution.Cancelled, workexecution.Superseded} {
				_, err = PrepareStop(latest, stopped, at.Add(time.Second))
				if kind, ok := errs.KindOf(err); !ok || kind != errs.KindTaskNotAbortable {
					t.Fatalf("current Task permits %s after edge Start: %v", stopped, err)
				}
			}
		})
	}
}

func checkGitCutoverRecovery(
	t *testing.T, task workexecution.Task, item workexecution.Item, forward workexecution.Attempt,
	executor ExecutorSnapshot, revision int64,
) {
	t.Helper()
	at := task.Deadline.Add(time.Second)
	evidence := *item.Input
	evidence.ID = ids.New(ids.KindPlan)
	attention, completed, err := workexecution.Finish(item, forward, workexecution.Completion{
		Outcome: workexecution.Failed, Evidence: evidence,
	}, at)
	if err != nil {
		t.Fatal(err)
	}
	task, err = workexecution.CountTransition(task, item, attention, at)
	if err != nil {
		t.Fatal(err)
	}
	deadline := at.Add(time.Minute)
	ready, err := workexecution.Retry(attention, completed, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: evidence, NotBefore: at, Deadline: deadline,
	}, at)
	if err != nil {
		t.Fatal(err)
	}
	task, err = workexecution.CountRetry(task, attention, ready, at)
	if err != nil {
		t.Fatal(err)
	}
	assigned, recovery, err := workexecution.Assign(
		ready, forward.Executor, ids.New(ids.KindAttempt), workexecution.Recovery, at, deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	task, err = workexecution.CountTransition(task, ready, assigned, at)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := TaskSnapshot{Task: task, Revision: revision}
	work := ItemSnapshot{Item: assigned, Revision: revision}
	attempt := AttemptSnapshot{Attempt: recovery, Revision: revision}
	if _, err := PrepareStart(snapshot, work, attempt, executor, at); err != nil {
		t.Fatalf("exact Git ingress recovery could not Start after forward deadline: %v", err)
	}
	snapshot.Task.GitRefreshCutover = nil
	if _, err := PrepareStart(snapshot, work, attempt, executor, at); err == nil {
		t.Fatal("Git ingress recovery could Start without its forward cutover grant")
	}
}
