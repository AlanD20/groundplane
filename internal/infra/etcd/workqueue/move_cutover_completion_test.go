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

func TestRecoveredMoveCutoverReleasesRetirementDependencyAndKeepsFailure(t *testing.T) {
	store := &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}
	initial := assignmentFixture(t, store, workexecution.PublicIngress, nil)
	task, edge := initial.Task.Task, initial.Item.Item
	task.Action = workexecution.ActionMove
	task.Scope = workexecution.Scope{
		ProjectID:     ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment),
	}
	task.ExpectedItems = 4
	task.Progress = workexecution.Progress{Running: 1, Waiting: 1, Succeeded: 2}
	edge.TargetID = edge.Placement.HostID
	claim := workexecution.Claim{HostID: edge.TargetID, ScopeID: edge.TargetID}
	edge.Claims = []workexecution.Claim{claim}
	edge, forward, err := workexecution.Assign(
		edge,
		initial.Executor.Record.Identity,
		initial.AttemptID,
		workexecution.Forward,
		initial.At,
		initial.Deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	started := initial.At.Add(time.Second)
	edge, forward, err = workexecution.Start(edge, forward, started)
	if err != nil {
		t.Fatal(err)
	}
	task.UpdatedAt = started
	task, err = workexecution.RecordMoveCutoverStart(task, edge, forward)
	if err != nil {
		t.Fatal(err)
	}
	failure := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	failedAt := started.Add(time.Second)
	edge, forward, err = workexecution.Finish(edge, forward, workexecution.Completion{
		Outcome: workexecution.Failed, Evidence: failure,
	}, failedAt)
	if err != nil {
		t.Fatal(err)
	}
	edge, err = workexecution.Retry(edge, forward, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: failure, NotBefore: failedAt, Deadline: initial.Deadline,
	}, failedAt)
	if err != nil {
		t.Fatal(err)
	}
	recoveryAssigned := failedAt.Add(time.Second)
	edge, recovery, err := workexecution.Assign(
		edge,
		forward.Executor,
		ids.New(ids.KindAttempt),
		workexecution.Recovery,
		recoveryAssigned,
		initial.Deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	recoveryStarted := recoveryAssigned.Add(time.Second)
	edge, recovery, err = workexecution.Start(edge, recovery, recoveryStarted)
	if err != nil {
		t.Fatal(err)
	}
	task.UpdatedAt = recoveryStarted
	task.Outcome, task.FirstFailure = workexecution.Failed, &failure
	evidence := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}
	owner := ClaimOwner{TaskID: task.ID, WorkItemID: edge.ID}
	request := Completion{
		Task: TaskSnapshot{Task: task, Revision: 1}, Item: ItemSnapshot{Item: edge, Revision: 1},
		Attempt: AttemptSnapshot{Attempt: recovery, Revision: 1},
		Slot: SlotSnapshot{
			Record: Slot{TaskID: task.ID, WorkItemID: edge.ID, AttemptID: recovery.ID}, Revision: 1,
		},
		Claims:     []ClaimSnapshot{{Claim: claim, Owner: &owner, Revision: 1}},
		HostEffect: HostEffectSnapshot{Owner: &owner, Revision: 1},
		Result: workexecution.Completion{
			Outcome:        workexecution.Succeeded,
			Evidence:       evidence,
			EffectsSettled: true,
		},
		At: recoveryStarted.Add(time.Second),
	}
	mismatched := request
	mismatched.Task.Task = workexecution.CloneTask(task)
	mismatched.Task.Task.MoveCutover.WorkItemID = ids.New(ids.KindWorkItem)
	if _, err := PrepareRecoveredMoveCutover(mismatched); err == nil {
		t.Fatal("another edge Work could satisfy the Move cutover")
	}
	ordinary, err := PrepareCompletion(request)
	if err != nil {
		t.Fatal(err)
	}
	for _, mutation := range ordinary.Mutations {
		if mutation.Key != ItemKey(edge.ID) {
			continue
		}
		settled, err := DecodeItem(mutation.Value)
		if err != nil || settled.Outcome != workexecution.Failed ||
			settled.Cleanup != workexecution.CleanupComplete {
			t.Fatalf("ordinary recovery lost its failed Work outcome: %+v / %v", settled, err)
		}
	}
	change, err := PrepareRecoveredMoveCutover(request)
	if err != nil {
		t.Fatal(err)
	}
	for _, condition := range change.Conditions {
		if condition.ModRevision != 0 {
			store.values[condition.Key] = keyvalue.KeyValue{
				Key:         condition.Key,
				ModRevision: condition.ModRevision,
			}
		}
	}
	forwardRaw, err := EncodeAttempt(forward)
	if err != nil {
		t.Fatal(err)
	}
	store.values[AttemptKey(forward.ID)] = keyvalue.KeyValue{Value: forwardRaw, ModRevision: 1}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	result, err := repository.Commit(t.Context(), change)
	if err != nil || !result.Succeeded {
		t.Fatalf("recovered cutover did not settle: %v / %v", result.Succeeded, err)
	}
	edge, revision := recoveryRecord(t, store, ItemKey(edge.ID), DecodeItem)
	if edge.Result == nil || *edge.Result != evidence || edge.FirstFailure == nil || *edge.FirstFailure != failure ||
		edge.FirstFailureAttempt != forward.Number ||
		edge.Cleanup != workexecution.CleanupNone ||
		!bytes.Equal(store.values[AttemptKey(forward.ID)].Value, forwardRaw) {
		t.Fatal("recovery replaced failure history or lost the applied evidence")
	}
	_, err = DependencyConditions(
		workexecution.Item{TaskID: task.ID, Dependencies: []string{edge.ID}},
		[]ItemSnapshot{{Item: edge, Revision: revision}},
	)
	if err != nil {
		t.Fatalf("source retirement cannot use the verified edge result: %v", err)
	}
}
