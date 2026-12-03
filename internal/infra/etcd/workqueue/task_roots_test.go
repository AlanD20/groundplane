package workqueue

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestReadTaskRootsUsesOneSnapshotAndOmitsMissing(t *testing.T) {
	const revision int64 = 7
	store := &taskRootReadStore{readAuthorizationStore: &readAuthorizationStore{
		assignmentStore: &assignmentStore{revision: revision, values: make(map[string]keyvalue.KeyValue)},
	}}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if tasks, err := repository.ReadTaskRoots(ctx, nil); err != nil || tasks == nil || len(tasks) != 0 ||
		len(store.revisions) != 0 {
		t.Fatalf("empty read = %v, %v with revisions %v", tasks, err, store.revisions)
	}
	at := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	requested := make([]string, maxTaskRootRead)
	for index := range requested {
		requested[index] = ids.NewAt(ids.KindTask, at, int64(index))
	}
	for _, index := range []int{120, 1, 0} {
		task := workexecution.Task{
			ID: requested[index], Actor: workexecution.OperatorActor, Action: workexecution.ActionDeploy,
			TargetID: ids.NewAt(ids.KindService, at, 1), CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Hour),
			AcceptedIntent: &workexecution.Input{ID: ids.NewAt(ids.KindPlan, at, 1), SHA256: strings.Repeat("a", 64)},
		}
		value, err := EncodeTask(task)
		if err != nil {
			t.Fatal(err)
		}
		key := TaskKey(task.ID)
		store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: revision, Value: value}
	}
	tasks, err := repository.ReadTaskRoots(ctx, requested)
	if err != nil || len(tasks) != 3 || tasks[0].ID != requested[0] || tasks[1].ID != requested[1] ||
		tasks[2].ID != requested[120] {
		t.Fatalf("read did not preserve ordered present roots: %+v, %v", tasks, err)
	}
	if !slices.Equal(store.revisions, []int64{0, revision}) {
		t.Fatalf("reads did not share one current snapshot: %v", store.revisions)
	}
	for _, invalidIDs := range [][]string{{requested[0], "bad-id"}, append(slices.Clone(requested), requested[0])} {
		before := len(store.revisions)
		_, err := repository.ReadTaskRoots(ctx, invalidIDs)
		if kind, _ := errs.KindOf(err); kind != errs.KindValidationFailed || len(store.revisions) != before {
			t.Fatalf("invalid request reached the store or produced the wrong error: %v", err)
		}
	}
	key := TaskKey(requested[1])
	for _, invalidValue := range [][]byte{store.values[TaskKey(requested[0])].Value, []byte("corrupt")} {
		store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: revision, Value: invalidValue}
		tasks, err := repository.ReadTaskRoots(ctx, requested[:2])
		if kind, _ := errs.KindOf(err); kind != errs.KindInternal || tasks != nil {
			t.Fatalf("invalid root returned usable partial data: %+v, %v", tasks, err)
		}
	}
}

type taskRootReadStore struct {
	*readAuthorizationStore
	revisions []int64
}

func (store *taskRootReadStore) GetMany(
	ctx context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	store.revisions = append(store.revisions, request.Revision)
	return store.readAuthorizationStore.GetMany(ctx, request)
}
