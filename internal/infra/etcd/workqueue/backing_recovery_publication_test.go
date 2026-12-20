package workqueue

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// Published recovery and its two consumer reservations must commit together,
// even when the complete change exceeds the ordinary WorkQueue ceiling.
func TestBackingRecoveryPublisherPromotesExactRestoreWithConsumerFences(t *testing.T) {
	ctx := t.Context()
	store := &assignmentStore{revision: 7, values: make(map[string]keyvalue.KeyValue)}
	queue := &Repository{store: store}
	publisher, err := NewBackingRecoveryPublisher(recoveryPublicationTestStore{store})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	backing := workexecution.Scope{ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment)}
	accepted := TaskSnapshot{Revision: store.revision, Task: workexecution.Task{
		ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor, Action: workexecution.ActionRestore,
		TargetID: backing.ProjectID, TargetName: "backing", Scope: backing, AcceptedIntent: &intent,
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Hour),
	}}
	task := accepted.Task
	task.Intent = workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	task.ExpectedItems = 1
	tenantID, projectID := ids.New(ids.KindTenant), ids.New(ids.KindProject)
	consumers := []workexecution.Scope{
		{TenantID: tenantID, ProjectID: projectID, EnvironmentID: ids.New(ids.KindEnvironment)},
		{TenantID: tenantID, ProjectID: projectID, EnvironmentID: ids.New(ids.KindEnvironment)},
	}
	serviceID := ids.New(ids.KindService)
	item := workexecution.Item{
		ID:         ids.New(ids.KindWorkItem),
		TaskID:     task.ID,
		TargetID:   serviceID,
		TargetName: "backing",
		Operation:  workexecution.BackingChange,
		Placement:  workexecution.Placement{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost)},
		Claims: []workexecution.Claim{{ScopeID: serviceID}, {ScopeID: backing.EnvironmentID},
			{ScopeID: consumers[0].EnvironmentID}, {ScopeID: consumers[1].EnvironmentID}},
		Phase:     workexecution.Ready,
		Input:     &task.Intent,
		Cleanup:   workexecution.CleanupNone,
		CreatedAt: at,
		UpdatedAt: at,
		Deadline:  task.Deadline,
	}
	taskKey := TaskKey(task.ID)
	acceptedBytes, err := EncodeTask(accepted.Task)
	if err != nil {
		t.Fatal(err)
	}
	store.values[taskKey] = keyvalue.KeyValue{Key: taskKey, Value: acceptedBytes, ModRevision: accepted.Revision}
	promotion, err := queue.PrepareAcceptedTaskPromotion(
		ctx,
		accepted,
		task,
		[]workexecution.Item{item},
		nil,
		false,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := PrepareAcceptedBackingTaskReservation(accepted, task, consumers)
	if err != nil {
		t.Fatal(err)
	}
	joined, err := JoinChanges(promotion, authority)
	if err != nil {
		t.Fatal(err)
	}
	guards := Change{}
	for i := 0; i < 105-len(joined.Conditions)-len(joined.Mutations); i++ {
		guards.Conditions = append(guards.Conditions, keyvalue.Condition{Key: fmt.Sprintf("/reviewed-source/%03d", i)})
	}
	if _, err := queue.Commit(ctx, promotion, authority, guards); err == nil {
		t.Fatal("ordinary WorkQueue accepted the oversized recovery promotion")
	}
	if _, err := publisher.Commit(ctx, "other-action", accepted, task, item, at, promotion, authority, guards); err == nil {
		t.Fatal("an unrelated preparation used the wider Backing recovery publication")
	}
	foreign := item
	foreign.ID = ids.New(ids.KindWorkItem)
	if _, err := publisher.Commit(ctx, BackingInstanceRestorePreparationKind, accepted, task, foreign, at, promotion, authority, guards); err == nil {
		t.Fatal("the wider publication accepted another Work item")
	}
	oversized := Change{}
	for i := range 24 {
		oversized.Conditions = append(
			oversized.Conditions,
			keyvalue.Condition{Key: fmt.Sprintf("/extra-source/%03d", i)},
		)
	}
	if _, err := publisher.Commit(ctx, BackingInstanceRestorePreparationKind, accepted, task, item, at,
		promotion, authority, guards, oversized); err != ErrBackingRecoveryPublicationBudget {
		t.Fatalf("oversized recovery must reject deterministically before writing: %v", err)
	}
	consumerEffect := environmentEffectKey(consumers[1].EnvironmentID, ids.New(ids.KindWorkItem))
	store.values[consumerEffect] = keyvalue.KeyValue{Key: consumerEffect, ModRevision: store.revision}
	result, err := publisher.Commit(
		ctx,
		BackingInstanceRestorePreparationKind,
		accepted,
		task,
		item,
		at,
		promotion,
		authority,
		guards,
	)
	if err != nil || result.Succeeded || store.values[taskKey].ModRevision != accepted.Revision ||
		store.values[ItemKey(item.ID)].ModRevision != 0 {
		t.Fatalf("a new consumer effect must fence the entire promotion: %v, %v", result, err)
	}
	delete(store.values, consumerEffect)
	result, err = publisher.Commit(
		ctx,
		BackingInstanceRestorePreparationKind,
		accepted,
		task,
		item,
		at,
		promotion,
		authority,
		guards,
	)
	if err != nil || !result.Succeeded || store.values[ItemKey(item.ID)].ModRevision != result.Revision ||
		store.values[taskKey].ModRevision != result.Revision {
		t.Fatalf("accepted restore did not publish atomically: %v, %v", result, err)
	}
	for _, scope := range append(consumers, backing) {
		if store.values[TaskReservationKey(workexecution.Claim{ScopeID: scope.EnvironmentID})].ModRevision != result.Revision {
			t.Fatalf("promotion missed reservation for %s", scope.EnvironmentID)
		}
	}
}

type recoveryPublicationTestStore struct{ *assignmentStore }

func (store recoveryPublicationTestStore) TransactBackingRecovery(ctx context.Context,
	conditions []keyvalue.Condition, mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	return store.Transact(ctx, conditions, mutations)
}
