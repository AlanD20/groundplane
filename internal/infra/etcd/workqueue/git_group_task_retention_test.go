package workqueue

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestNativeGitGroupTaskRetentionBlocksCollectionUntilResultConsumed(t *testing.T) {
	ctx := t.Context()
	store := &readAuthorizationStore{assignmentStore: &assignmentStore{
		revision: 1, values: make(map[string]keyvalue.KeyValue),
	}}
	queue, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	created := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	finished := created.Add(time.Second)
	expires := finished.Add(workexecution.TaskHistoryRetention)
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	task := workexecution.Task{ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor,
		Scope: workexecution.Scope{
			TenantID:      ids.New(ids.KindTenant),
			ProjectID:     ids.New(ids.KindProject),
			EnvironmentID: ids.New(ids.KindEnvironment),
		},
		Action: workexecution.ActionDeploy, TargetID: ids.New(ids.KindReleaseGroup), TargetName: "Group",
		AcceptedIntent: &input, CreatedAt: created, UpdatedAt: finished, Deadline: created.Add(time.Minute),
		FinishedAt: &finished, RetainUntil: &expires, PublicationComplete: true, Outcome: workexecution.Failed}
	value, err := EncodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	runID := ids.New(ids.KindOperation)
	pin, err := PrepareGitGroupTaskRetention(task.ID, runID)
	if err != nil {
		t.Fatal(err)
	}
	taskKey := TaskKey(task.ID)
	result, err := queue.Commit(ctx, pin, Change{
		Conditions: []keyvalue.Condition{{Key: taskKey}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: taskKey, Value: value}},
	})
	if err != nil || !result.Succeeded {
		t.Fatalf("put native Task proof: %+v, %v", result, err)
	}
	snapshot := TaskSnapshot{Task: task, Revision: result.Revision}
	begin, err := PrepareCollection(snapshot, expires.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if result, err := queue.Commit(ctx, begin); err != nil || result.Succeeded {
		t.Fatalf("active Git Group Task collection: %+v, %v", result, err)
	}
	guard := keyvalue.Condition{Key: taskKey, ModRevision: snapshot.Revision}
	if _, err := PrepareGitGroupTaskRetentionRelease(ctx, store, task.ID, ids.New(ids.KindOperation), guard); err == nil {
		t.Fatal("different Group Run released accepted Task")
	}
	consume, err := PrepareGitGroupTaskRetentionRelease(ctx, store, task.ID, runID, guard)
	if err != nil {
		t.Fatal(err)
	}
	resultKey := "/test/git-group-result"
	if result, err := queue.Commit(ctx, consume, Change{
		Conditions: []keyvalue.Condition{{Key: resultKey}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: resultKey, Value: []byte("failed")}},
	}); err != nil || !result.Succeeded {
		t.Fatalf("consume exact terminal proof: %+v, %v", result, err)
	}
	if result, err := queue.Commit(ctx, begin); err != nil || !result.Succeeded {
		t.Fatalf("released proof did not allow ordinary collection: %+v, %v", result, err)
	}
}
