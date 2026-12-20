package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRollbackShutdownTakeoverPinsRestartExclusionAndSingleDispatch(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	preflight := store.revision
	grantRevision := store.commit(t, workqueue.Change{})
	grant := managedPostgresRollbackFence{revision: grantRevision, deadline: now.Add(time.Second),
		record: storedManagedPostgresRollbackFenceGrant{Attempt: ref, RecordedAt: now, PreflightRevision: preflight,
			PreflightProof: testInput("a"), Effect: change.RollbackEffect{Step: change.FenceCurrent, Sequence: 1}}}
	disableKey := managedPostgresRollbackFenceActionKey(ref.WorkID, PostgresFenceDisableRestart)
	disable, err := prepareManagedPostgresRollbackMutation(
		nil,
		disableKey,
		managedPostgresRollbackFenceActionKind,
		storedManagedPostgresRollbackFenceAction{
			Attempt:    ref,
			RecordedAt: now,
			Request: ManagedPostgresRollbackFenceActionRequest{
				GrantRevision: grantRevision, Effect: grant.record.Effect, Action: PostgresFenceDisableRestart,
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	disabledRevision := store.commit(t, disable)
	rollbackJoinedMarkVersions(store, disable)
	actions, err := repository.readManagedPostgresRollbackFenceActions(ctx, ref, store.revision, grant)
	if err != nil {
		t.Fatal(err)
	}
	actor := ref.Executor
	actor.Generation++
	at := now.Add(time.Minute)
	lease, err := repository.prepareManagedPostgresRollbackShutdownTakeover(ctx, ref, store.revision, actor,
		managedPostgresRollbackFenceClosure{grant: grant, actions: actions}, actions.Conditions, at)
	if err != nil {
		t.Fatal(err)
	}
	lease.Scope.Recovery.Revision = store.commit(t, lease.Change)
	rollbackJoinedMarkVersions(store, lease.Change)
	shutdownKey := managedPostgresRollbackFenceActionKey(ref.WorkID, PostgresFenceRequestShutdown)
	leaseKey := managedPostgresRollbackShutdownTakeoverKey(ref.WorkID, actor)
	shutdown, err := prepareManagedPostgresRollbackMutation(
		[]keyvalue.Condition{{Key: shutdownKey}, {Key: disableKey, ModRevision: disabledRevision},
			{
				Key:         leaseKey,
				ModRevision: lease.Scope.Recovery.Revision,
			}},
		shutdownKey,
		managedPostgresRollbackFenceActionKind,
		storedManagedPostgresRollbackFenceAction{Attempt: ref, RecordedAt: at.Add(time.Second), Takeover: &lease.Scope,
			Request: ManagedPostgresRollbackFenceActionRequest{
				GrantRevision: grantRevision,
				Effect:        grant.record.Effect,
				Action:        PostgresFenceRequestShutdown,
			}},
	)
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, shutdown)
	rollbackJoinedMarkVersions(store, shutdown)
	closed, err := repository.readManagedPostgresRollbackFenceActions(ctx, ref, revision, grant)
	if err != nil || closed.ShutdownRevision != revision || closed.ShutdownTakeover == nil ||
		*closed.ShutdownTakeover != lease.Scope {
		t.Fatalf("late shutdown did not reopen its exact reservation: %v", err)
	}
	if result, err := store.Transact(ctx, shutdown.Conditions, shutdown.Mutations); err != nil || result.Succeeded {
		t.Fatalf("late shutdown could be admitted twice: %+v, %v", result, err)
	}
	changed := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: leaseKey, Value: store.at(leaseKey, revision).Value,
	}}})
	if _, err := repository.readManagedPostgresRollbackFenceActions(ctx, ref, changed, grant); err == nil {
		t.Fatal("late shutdown accepted a substituted lease revision")
	}
}
