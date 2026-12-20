package etcd

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	measureCapacityPostgresRestoreConsumers         = "measure-eight-consumer-environments"
	measureCapacityDistinctPostgresRestoreConsumers = "measure-eight-distinct-tenant-environments"
)

func TestDirectPostgresRestoreEightConsumerCapacity(t *testing.T) {
	t.Run("distinct environments", func(t *testing.T) {
		testInstanceRestoreSelectionAndWork(t, true, false, measureCapacityPostgresRestoreConsumers)
	})
	t.Run("distinct tenants", func(t *testing.T) {
		testInstanceRestoreSelectionAndWork(t, true, false, measureCapacityDistinctPostgresRestoreConsumers)
	})
}

func capacityPostgresRestoreFixture(mode string) bool {
	return mode == measureCapacityPostgresRestoreConsumers || mode == measureCapacityDistinctPostgresRestoreConsumers
}

func seedPostgresRestoreCapacityConsumers(
	t *testing.T,
	store *memoryHierarchyStore,
	backing backingservices.Record,
	mode string,
) {
	t.Helper()
	tenant, project := ids.New(ids.KindTenant), ids.New(ids.KindProject)
	for index := range 8 {
		if mode == measureCapacityDistinctPostgresRestoreConsumers {
			tenant, project = ids.New(ids.KindTenant), ids.New(ids.KindProject)
		}
		seedPostgresRestoreConsumerEnvironment(
			t,
			store,
			backing,
			tenant,
			project,
			fmt.Sprintf("consumer-%d", index+1),
			1,
		)
	}
}

func measurePostgresRestoreCapacityPromotion(t *testing.T, store *memoryHierarchyStore, queue *workqueue.Repository,
	input BackingInstanceRestoreWorkInput, prepared PreparedBackingInstanceRestoreWork, promote workqueue.Change,
) (keyvalue.TransactionResult, error) {
	t.Helper()
	ctx := t.Context()
	if !prepared.DirectPostgresRestore || input.Plan.PriorRuntime == nil || len(prepared.Item.Claims) != 10 {
		t.Fatal("expected present primary, Backing Service, and nine Environment claims")
	}
	measurePostgresRestoreCapacityChange(t, "promotion", queue, promote, prepared.Authority)
	publisher, err := workqueue.NewBackingRecoveryPublisher(testPostgresRestorePromotionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	result, err := publisher.Commit(ctx, workqueue.BackingInstanceRestorePreparationKind, input.Accepted,
		prepared.Task, prepared.Item, input.PreparedAt, promote, prepared.Authority)
	if !errors.Is(err, workqueue.ErrBackingRecoveryPublicationBudget) || result.Succeeded {
		t.Fatalf("expected the current restore publication operation cap, got %+v %v", result, err)
	}
	return publisher.CommitDirectPostgresRestore(
		ctx,
		input.Accepted,
		prepared.Task,
		prepared.Item,
		input.PreparedAt,
		promote,
		prepared.Authority,
	)
}

func (store testPostgresRestorePromotionStore) TransactDirectPostgresRestore(ctx context.Context,
	conditions []keyvalue.Condition, mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	if err := validateDirectPostgresRestoreOperationArms(len(conditions), len(mutations), 0); err != nil {
		return keyvalue.TransactionResult{}, err
	}
	return store.Transact(ctx, conditions, mutations)
}

func measurePostgresRestoreCapacityAssignment(t *testing.T, queue *workqueue.Repository, changes ...workqueue.Change) {
	t.Helper()
	measurePostgresRestoreCapacityChange(t, "assignment", queue, changes...)
	if result, err := queue.Commit(t.Context(), changes...); err == nil || result.Succeeded {
		t.Fatalf("expected the current assignment operation cap, got %+v %v", result, err)
	} else {
		t.Logf("ordinary assignment rejected: %v", err)
	}
}

func measurePostgresRestoreCapacityChange(
	t *testing.T,
	phase string,
	queue *workqueue.Repository,
	changes ...workqueue.Change,
) workqueue.Change {
	t.Helper()
	joined, err := workqueue.JoinChanges(changes...)
	if err != nil {
		t.Fatal(err)
	}
	budget, err := queue.Measure(t.Context(), joined)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s: %d comparisons, %d writes, %d operations, %d encoded bytes",
		phase, len(joined.Conditions), len(joined.Mutations), budget.Operations, budget.Bytes)
	return joined
}
