package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestUnassignedPostgresRollbackRevocationCannotRaceEffectGrant(t *testing.T) {
	fixture := newRollbackZeroEffectFixture(t)
	ctx, queue := t.Context(), fixture.repository.work
	at := fixture.at.Add(3 * time.Second)
	view, err := queue.ReadWork(ctx, fixture.ref.TaskID, fixture.ref.WorkID, 0)
	if err != nil {
		t.Fatal(err)
	}
	stop, err := workqueue.PrepareStop(view.Task, workexecution.Cancelled, at)
	if err != nil {
		t.Fatal(err)
	}
	revision := fixture.store.commit(t, stop)
	view, err = queue.ReadWork(ctx, fixture.ref.TaskID, fixture.ref.WorkID, revision)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := fixture.repository.ReadUnassignedAuthority(ctx, view, false)
	if err != nil {
		t.Fatal(err)
	}
	revoke, err := workqueue.PrepareRevocation(view.Task, view.Item, workexecution.Cancelled, at)
	if err != nil {
		t.Fatal(err)
	}
	grantKey := postgresRollbackFenceGrantKey(fixture.ref.WorkID)
	fixture.store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: grantKey, Value: []byte("competing rollback effect"),
	}}})
	if result, err := queue.Commit(ctx, revoke, authority); err != nil || result.Succeeded {
		t.Fatalf("unassigned revoke ignored a first-grant CAS collision: %+v, %v", result, err)
	}
	fixture.requireLocks(t, true, 0)
	fixture.requirePins(t, true)
	fixture.store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationDelete, Key: grantKey,
	}}})
	if result, err := queue.Commit(ctx, revoke, authority); err != nil || !result.Succeeded {
		t.Fatalf("unchanged unassigned rollback could not revoke: %+v, %v", result, err)
	}
	// The aggregate owner releases only after the durable revocation result.
	fixture.requireLocks(t, true, 0)
	fixture.requirePins(t, true)
}
