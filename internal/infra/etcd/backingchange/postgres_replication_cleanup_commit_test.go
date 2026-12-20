package backingchange

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type protectedPostgresCleanupStore struct {
	*mvccStore
	compares int
	writes   int
}

func protectedCleanupTestRepository(
	t *testing.T,
	store *mvccStore,
	ref AttemptRef,
) (*Repository, *protectedPostgresCleanupStore) {
	t.Helper()
	var storage workqueue.Store = store
	var bounded *protectedPostgresCleanupStore
	if store.at(postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID), store.revision) != nil {
		bounded = &protectedPostgresCleanupStore{mvccStore: store}
		storage = bounded
	}
	repository, err := NewRepository(storage)
	if err != nil {
		t.Fatal(err)
	}
	return repository, bounded
}

func (store *protectedPostgresCleanupStore) MeasureTransaction(_ context.Context,
	conditions []keyvalue.Condition, mutations []keyvalue.Mutation,
) (keyvalue.TransactionBudget, error) {
	return keyvalue.TransactionBudget{Operations: len(conditions) + len(mutations)}, nil
}

func (store *protectedPostgresCleanupStore) TransactDirectPostgresRestore(ctx context.Context,
	conditions []keyvalue.Condition, mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	store.compares, store.writes = len(conditions), len(mutations)
	return store.Transact(ctx, conditions, mutations)
}

func verifyProtectedCleanupTransactionArms(t *testing.T, store *protectedPostgresCleanupStore) {
	t.Helper()
	if store.compares+store.writes <= keyvalue.MaximumOperations ||
		max(store.compares, store.writes) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
		t.Fatalf(
			"protected cleanup did not use the bounded per-arm lane: %d comparisons, %d writes",
			store.compares,
			store.writes,
		)
	}
	t.Logf("protected cleanup retained %d comparisons and %d writes in one transaction", store.compares, store.writes)
}
