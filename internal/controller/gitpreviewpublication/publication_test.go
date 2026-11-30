package gitpreviewpublication

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPreviewOwnershipRequiresExactNativeAppliedReceipt(t *testing.T) {
	created := time.Now().UTC().Add(-time.Minute)
	finished, deadline, retain := created.Add(time.Second), created.Add(time.Minute), created.Add(time.Hour)
	host, taskID := ids.New(ids.KindHost), ids.New(ids.KindTask)
	workID := ids.DeriveAt(ids.KindWorkItem, created, taskID, publicingressoperator.ApplyKind)
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("1", 64)}
	task := workexecution.Task{
		ID: taskID, Action: publicingressoperator.TaskAction, TargetID: host, Actor: workexecution.OperatorActor,
		Intent: input, CreatedAt: created, UpdatedAt: finished, Deadline: deadline, ExpectedItems: 1,
		PublicationComplete: true, Progress: workexecution.Progress{Succeeded: 1}, Outcome: workexecution.Succeeded,
		FinishedAt: &finished, RetainUntil: &retain,
	}
	item := workexecution.Item{
		ID: workID, TaskID: taskID, Operation: workexecution.PublicIngress, TargetID: host,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host},
		Claims:    []workexecution.Claim{{HostID: host, ScopeID: host}}, Input: &input, Phase: workexecution.Ready,
		Cleanup: workexecution.CleanupNone, CreatedAt: created, UpdatedAt: created, Deadline: deadline,
	}
	identity := workexecution.Identity{Executor: workexecution.Agent, HostID: host,
		AgentID: ids.New(ids.KindAgent), Generation: 1}
	item, attempt, err := workexecution.Assign(
		item, identity, ids.New(ids.KindAttempt), workexecution.Forward, created, deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	item, attempt, err = workexecution.Start(item, attempt, created)
	if err != nil {
		t.Fatal(err)
	}
	owner := keyvalue.Versioned[Ownership]{Revision: 3, ReadRevision: 10, Record: Ownership{
		LifecycleKey: "pr-preview.owner." + strings.Repeat("a", 64), Generation: 1, HeadRevision: 2,
		HeadSHA: strings.Repeat("8", 40), ConnectionGeneration: 3, EnvironmentID: ids.New(ids.KindEnvironment),
		HostID: host, RouteID: ids.New(ids.KindRoute), ServiceID: ids.New(ids.KindService),
		Hostname: "pr-8.preview.example.test", ReleaseID: ids.New(ids.KindDeployment), PublicationTaskID: taskID,
		IdempotencyKey:   "pr-preview.publish-hostname." + strings.Repeat("b", 64),
		ReviewedRevision: 2, ReviewToken: strings.Repeat("4", 64),
		Applied: ingressexecution.Report{Result: ingressexecution.Applied, Receipt: &ingressexecution.Receipt{
			RuntimeID: strings.Repeat("c", 64), Revision: 3, Digest: "sha256:" + strings.Repeat("5", 64),
		}},
	}}
	evidence, err := ingressexecution.ResultReference(attempt, owner.Record.Applied)
	if err != nil {
		t.Fatal(err)
	}
	item, attempt, err = workexecution.Finish(item, attempt, workexecution.Completion{
		Outcome: workexecution.Succeeded, Evidence: evidence, EffectsSettled: true,
	}, finished)
	if err != nil {
		t.Fatal(err)
	}
	store := &receiptStore{values: make(map[string]keyvalue.KeyValue)}
	put := func(key string, at int64, raw []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		store.values[key] = keyvalue.KeyValue{Key: key, Value: raw, ModRevision: at}
	}
	rawTask, err := workqueue.EncodeTask(task)
	put(workqueue.TaskKey(taskID), 9, rawTask, err)
	rawWork, err := workqueue.EncodeItem(item)
	put(workqueue.ItemKey(workID), 8, rawWork, err)
	rawAttempt, err := workqueue.EncodeAttempt(attempt)
	put(workqueue.AttemptKey(attempt.ID), 8, rawAttempt, err)
	member, err := recordcodec.Encode("execution_owner", workqueue.ClaimOwner{TaskID: taskID, WorkItemID: workID})
	put(workqueue.TaskItemKey(taskID, workID), 5, member, err)
	index, err := recordcodec.Encode("execution_slot", workqueue.Slot{
		TaskID: taskID, WorkItemID: workID, AttemptID: attempt.ID,
	})
	put(workqueue.AttemptIndexKey(workID, 1), 6, index, err)
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := workqueue.TaskSnapshot{Task: task, Revision: 9}
	if guards, err := ReadAppliedReceipt(t.Context(), queue, snapshot, owner); err != nil || len(guards) != 4 {
		t.Fatalf("exact applied receipt was refused: %#v %v", guards, err)
	}
	owner.Record.Applied.Receipt.Digest = "sha256:" + strings.Repeat("0", 64)
	if _, err := ReadAppliedReceipt(t.Context(), queue, snapshot, owner); err == nil {
		t.Fatal("a successful native Task proved a substituted ingress publication")
	}
}

type receiptStore struct {
	workqueue.Store
	values map[string]keyvalue.KeyValue
}

func (store *receiptStore) GetMany(_ context.Context, input keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error) {
	result := &keyvalue.GetManyResult{ReadRevision: 10, Values: make([]*keyvalue.KeyValue, len(input.Keys))}
	for index, key := range input.Keys {
		if value, found := store.values[key]; found {
			value.Value = bytes.Clone(value.Value)
			result.Values[index] = &value
		}
	}
	return result, nil
}
