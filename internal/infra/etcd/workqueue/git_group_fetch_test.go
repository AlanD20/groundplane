package workqueue

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestGroupFetchCollectionInvalidatesStagedAuthority(t *testing.T) {
	// GRP-05 / TASK-174: terminal Task and replay availability bound staged
	// admission. Entering retention collection must fence a previously read
	// receipt even while its exact Task and receipt records still exist.
	ctx := t.Context()
	store := &readAuthorizationStore{
		assignmentStore: &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)},
	}
	queue, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	serviceID, requestID := ids.New(ids.KindService), ids.New(ids.KindOperation)
	environmentID := ids.New(ids.KindEnvironment)
	task := workexecution.Task{
		ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor, Action: workexecution.ActionFetch,
		Scope: workexecution.Scope{
			TenantID:      ids.New(ids.KindTenant),
			ProjectID:     ids.New(ids.KindProject),
			EnvironmentID: environmentID,
		},
		TargetID: ids.New(ids.KindHost), TargetName: imagefetch.RegistryAuthority + "/gitdelivery/" +
			strings.ToLower(serviceID+"/"+requestID) + "@sha256:" + strings.Repeat("b", 64),
		Intent: intent, AcceptedIntent: &intent, CreatedAt: createdAt, UpdatedAt: createdAt,
		Deadline: createdAt.Add(time.Hour), PublicationComplete: true,
		ExpectedItems: 1, Progress: workexecution.Progress{Succeeded: 1},
	}
	marker := reservationTestMarker(task)
	marker.Locator.ScopeKind = idempotency.IdempotencyScopeEnvironment
	marker.Locator.ScopeID = environmentID
	marker.Locator.Route = "/services/{id}/images/fetch"
	marker.Locator.Key = "git.fetch." + requestID
	markerKey, err := idempotency.IdempotencyMarkerKey(marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	taskValue, err := EncodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	markerValue, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	locator, err := encode("execution_replay", marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string][]byte{TaskKey(task.ID): taskValue, markerKey: markerValue, replayBindingKey(task.ID): locator} {
		store.values[key] = keyvalue.KeyValue{Key: key, Value: value, ModRevision: store.revision}
	}
	finishedAt := createdAt.Add(time.Second)
	collectAt := finishedAt.Add(workexecution.TaskHistoryRetention)
	finish, err := queue.PrepareTaskFinish(
		ctx,
		TaskSnapshot{Task: task, Revision: store.revision},
		finishedAt,
		collectAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	result, err := queue.Commit(ctx, finish)
	if err != nil || !result.Succeeded {
		t.Fatalf("finish Fetch = %v, %v", result, err)
	}
	scope := gitgroupauthority.Environment(environmentID)
	staged, err := gitgroupauthority.ReadAt(ctx, store, result.Revision, scope)
	if err != nil || len(staged) != 1 || staged[0].ModRevision != result.Revision ||
		store.values[markerKey].ModRevision != result.Revision {
		t.Fatalf("terminal Fetch and scoped epoch did not publish together: %v, %v", staged, err)
	}
	completed, _, err := queue.ReadTask(ctx, task.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	other, err := gitgroupauthority.AppendMutations(nil, gitgroupauthority.Environment(ids.New(ids.KindEnvironment)))
	if err != nil {
		t.Fatal(err)
	}
	if result, err := store.Transact(ctx, staged, other); err != nil || !result.Succeeded {
		t.Fatalf("unrelated Environment lost current Fetch authority: %v, %v", result, err)
	}
	collection, err := PrepareCollection(completed, collectAt)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := queue.Commit(ctx, collection); err != nil || !result.Succeeded {
		t.Fatalf("begin Fetch collection = %v, %v", result, err)
	}
	if store.values[markerKey].ModRevision != staged[0].ModRevision {
		t.Fatal("collection removed the still-retained exact Fetch receipt")
	}
	if result, err := store.Transact(ctx, staged, other); err != nil || result.Succeeded {
		t.Fatalf("stale staged receipt authorized after collection began: %v, %v", result, err)
	}
	collecting, _, err := queue.ReadTask(ctx, task.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	repeat, err := PrepareCollection(collecting, collectAt)
	if err != nil {
		t.Fatal(err)
	}
	for _, mutation := range repeat.Mutations {
		if mutation.Key == scope.Key() {
			t.Fatal("already collecting Fetch advanced its scoped epoch again")
		}
	}
}
