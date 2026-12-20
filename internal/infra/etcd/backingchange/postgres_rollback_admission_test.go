package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresRollbackCannotAcquireOnlyPartOfItsLifecycleScope(t *testing.T) {
	ctx := t.Context()
	store, repository, forward, at := nativeCutoverFixture(t)
	view, err := repository.load(ctx, forward, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	rollback := workexecution.Task{ID: ids.New(ids.KindTask), CreatedAt: at}
	environments := make(map[string]workexecution.Scope)
	var release []keyvalue.Mutation
	for _, lock := range view.state.Locks {
		environments[lock.EnvironmentID] = workexecution.Scope{EnvironmentID: lock.EnvironmentID}
		release = append(release, keyvalue.Mutation{Type: keyvalue.MutationDelete,
			Key: hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID)})
	}
	if _, _, err := repository.preparePostgresRollbackLocks(ctx, rollback, environments, store.revision, at); err == nil {
		t.Fatal("rollback acquired lifecycle locks still owned by the forward Task")
	}
	store.commit(t, workqueue.Change{Mutations: release})
	prepared, locks, err := repository.preparePostgresRollbackLocks(
		ctx,
		rollback,
		environments,
		store.revision,
		at.Add(time.Second),
	)
	if err != nil || len(locks) != len(environments) {
		t.Fatalf("could not prepare both rollback scopes: %+v, %v", locks, err)
	}
	competingKey := hierarchy.EnvironmentOperationLockKey(locks[0].EnvironmentID)
	encoded, err := backupruntime.EncodeBackupOperationLockRecord(view.state.Locks[0])
	if err != nil {
		t.Fatal(err)
	}
	store.commit(
		t,
		workqueue.Change{
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: competingKey, Value: encoded}},
		},
	)
	result, err := store.Transact(ctx, prepared.Conditions, prepared.Mutations)
	if err != nil || result.Succeeded {
		t.Fatalf("stale rollback admission committed after a competing lock: %+v, %v", result, err)
	}
	if store.at(hierarchy.EnvironmentOperationLockKey(locks[1].EnvironmentID), store.revision) != nil {
		t.Fatal("rollback partially acquired the remaining lifecycle scope")
	}
	store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: competingKey}}},
	)
	prepared, _, err = repository.preparePostgresRollbackLocks(
		ctx,
		rollback,
		environments,
		store.revision,
		at.Add(2*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, prepared)
	for _, lock := range locks {
		saved := store.at(hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID), revision)
		epoch := store.at(hierarchy.EnvironmentMutationEpochKey(lock.EnvironmentID), revision)
		if saved == nil || epoch == nil || saved.ModRevision != revision || epoch.ModRevision != revision {
			t.Fatalf("lock and mutation epoch did not land together for %s", lock.EnvironmentID)
		}
		decoded, err := backupruntime.DecodeBackupOperationLockRecord(saved.Value)
		if err != nil || decoded.TaskID != rollback.ID {
			t.Fatalf("rollback did not own the new lock: %+v, %v", decoded, err)
		}
	}
}
