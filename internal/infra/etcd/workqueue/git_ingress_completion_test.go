package workqueue

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestRecoveredGitIngressPreservesFailedAttemptAndRecordsAppliedWork(t *testing.T) {
	store := &assignmentStore{revision: 2, values: make(map[string]keyvalue.KeyValue)}
	request, forward := gitIngressRecoveryFixture(t, store)
	stopped := request
	stopped.Task.Task.Stop = &workexecution.StopRequest{
		Outcome:     workexecution.Cancelled,
		RequestedAt: request.Task.Task.UpdatedAt,
	}
	revoked := request
	revoked.Item.Item.ForwardRevoked = true
	foreign := forward
	foreign.Attempt.Executor.HostID = ids.New(ids.KindHost)
	unstarted := forward
	unstarted.Attempt.StartedAt = nil
	otherInput := forward
	otherInput.Attempt.Input.ID = ids.New(ids.KindPlan)
	uncertain := request
	uncertain.Result.EffectsSettled = false
	for _, test := range []struct {
		name    string
		request Completion
		forward AttemptSnapshot
	}{
		{"stopped task", stopped, forward},
		{"revoked work", revoked, forward},
		{"foreign forward host", request, foreign},
		{"unstarted forward", request, unstarted},
		{"foreign forward input", request, otherInput},
		{"uncertain result", uncertain, forward},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := PrepareRecoveredGitIngress(test.request, test.forward); err == nil {
				t.Fatal("ineligible recovery recorded successful Git ingress")
			}
		})
	}

	change, err := PrepareRecoveredGitIngress(request, forward)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	for _, condition := range change.Conditions {
		if condition.ModRevision != 0 {
			store.values[condition.Key] = keyvalue.KeyValue{
				Key:         condition.Key,
				ModRevision: condition.ModRevision,
			}
		}
	}
	failedKey := AttemptKey(forward.Attempt.ID)
	failedBytes, err := EncodeAttempt(forward.Attempt)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	store.values[failedKey] = keyvalue.KeyValue{Key: failedKey, ModRevision: 2, Value: failedBytes}
	result, err := queue.Commit(t.Context(), change)
	if err != nil || result.Succeeded {
		t.Fatalf(
			"changed forward evidence did not fence completion: %v / %v",
			result.Succeeded,
			err,
		)
	}
	store.values[failedKey] = keyvalue.KeyValue{
		Key:         failedKey,
		ModRevision: forward.Revision,
		Value:       failedBytes,
	}
	result, err = queue.Commit(t.Context(), change)
	if err != nil || !result.Succeeded {
		t.Fatalf("exact applied result did not settle: %v / %v", result.Succeeded, err)
	}
	work, _ := recoveryRecord(t, store, ItemKey(request.Item.Item.ID), DecodeItem)
	task, _ := recoveryRecord(t, store, TaskKey(request.Task.Task.ID), DecodeTask)
	applied, _ := recoveryRecord(t, store, AttemptKey(request.Attempt.Attempt.ID), DecodeAttempt)
	outcome, err := workexecution.CompletionOutcome(task)
	if err != nil || outcome != workexecution.Succeeded || work.Phase != workexecution.Settled ||
		work.Outcome != workexecution.Succeeded || work.Cleanup != workexecution.CleanupNone ||
		work.Result == nil || *work.Result != request.Result.Evidence || applied.Result == nil || *applied.Result != *work.Result ||
		work.FirstFailure == nil || *work.FirstFailure != *forward.Attempt.Result || work.FirstFailureAttempt != forward.Attempt.Number ||
		task.FirstFailure == nil || *task.FirstFailure != *work.FirstFailure || !bytes.Equal(store.values[failedKey].Value, failedBytes) {
		t.Fatalf(
			"Applied recovery did not preserve failed history and settle the Git child: outcome=%s error=%v",
			outcome,
			err,
		)
	}
}

func gitIngressRecoveryFixture(t *testing.T, store *assignmentStore) (Completion, AttemptSnapshot) {
	t.Helper()
	initial := assignmentFixture(t, store, workexecution.PublicIngress, nil)
	task, item := initial.Task.Task, initial.Item.Item
	task.Action = workexecution.ActionDeploy
	task.AcceptedIntent = &task.Intent
	task.Scope = workexecution.Scope{
		TenantID: ids.New(
			ids.KindTenant,
		), ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment),
	}
	task.After = []string{ids.New(ids.KindTask)}
	task.ExpectedItems = 3
	task.Progress = workexecution.Progress{Running: 1, Succeeded: 2}
	item.ID, item.TargetID = workexecution.GitRefreshEdgeWorkID(task), item.Placement.HostID
	claim := workexecution.Claim{HostID: item.TargetID, ScopeID: item.TargetID}
	item.Claims = []workexecution.Claim{claim}
	item.Dependencies = []string{ids.New(ids.KindWorkItem), ids.New(ids.KindWorkItem)}
	item, forward, err := workexecution.Assign(
		item,
		initial.Executor.Record.Identity,
		initial.AttemptID,
		workexecution.Forward,
		initial.At,
		initial.Deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	item, forward, err = workexecution.Start(item, forward, initial.At.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	failedAt := initial.At.Add(2 * time.Second)
	failure := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	item, forward, err = workexecution.Finish(item, forward, workexecution.Completion{
		Outcome: workexecution.Failed, Evidence: failure,
	}, failedAt)
	if err != nil {
		t.Fatal(err)
	}
	item, err = workexecution.Retry(item, forward, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: failure, NotBefore: failedAt, Deadline: initial.Deadline,
	}, failedAt)
	if err != nil {
		t.Fatal(err)
	}
	replacement := forward.Executor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), 2
	item, recovery, err := workexecution.Assign(item, replacement, ids.New(ids.KindAttempt),
		workexecution.Recovery, failedAt.Add(time.Second), initial.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	started := failedAt.Add(2 * time.Second)
	item, recovery, err = workexecution.Start(item, recovery, started)
	if err != nil {
		t.Fatal(err)
	}
	task.Outcome, task.FirstFailure, task.UpdatedAt = workexecution.Failed, &failure, started
	owner := ClaimOwner{TaskID: task.ID, WorkItemID: item.ID}
	return Completion{
		Task: TaskSnapshot{Task: task, Revision: 2}, Item: ItemSnapshot{Item: item, Revision: 2},
		Attempt: AttemptSnapshot{Attempt: recovery, Revision: 2},
		Slot: SlotSnapshot{
			Record:   Slot{TaskID: task.ID, WorkItemID: item.ID, AttemptID: recovery.ID},
			Revision: 2,
		},
		Claims:     []ClaimSnapshot{{Claim: claim, Owner: &owner, Revision: 2}},
		HostEffect: HostEffectSnapshot{Owner: &owner, Revision: 2},
		Result: workexecution.Completion{
			Outcome: workexecution.Succeeded, EffectsSettled: true,
			Evidence: workexecution.Input{
				ID:     ids.New(ids.KindPlan),
				SHA256: strings.Repeat("c", 64),
			},
		},
		At: started.Add(time.Second),
	}, AttemptSnapshot{Attempt: forward, Revision: 1}
}
