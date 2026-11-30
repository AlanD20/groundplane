package etcd

import (
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestPreviewPoolAndOrdinaryReservationShareAdmission(t *testing.T) {
	for _, first := range []string{"preview", "ordinary"} {
		t.Run(first, func(t *testing.T) {
			store := newMemoryHierarchyStore()
			store.revision = 1
			planner := networkreservations.NewPlanner(store)
			root := netip.MustParsePrefix("10.0.0.0/8")
			owner := previewPoolTestOwner(1)
			pool := networkreservations.PreviewPoolReservation{
				TenantID: owner.TenantID, ProjectID: owner.ProjectID, CIDR: "10.3.0.0/26", Quota: 4,
			}
			preview, err := planner.PreparePreviewPool(t.Context(), root, pool, 1)
			if err != nil {
				t.Fatal(err)
			}
			guard, err := planner.GuardOrdinaryEnvironmentPool(t.Context(), owner.EnvironmentID, "10.3.0.32/28", 1)
			if err != nil {
				t.Fatal(err)
			}
			ordinary := workqueue.Change{
				Conditions: []keyvalue.Condition{guard, {Key: networkreservations.EnvironmentPoolRegistryKey}},
				Mutations: []keyvalue.Mutation{previewPoolTestMutation(t, map[string]string{
					owner.EnvironmentID: "10.3.0.32/28",
				})},
			}
			if first == "preview" {
				commitPreviewPoolTestChange(t, store, preview, true)
				commitPreviewPoolTestChange(t, store, ordinary, false)
				_, err = planner.GuardOrdinaryEnvironmentPool(t.Context(), owner.EnvironmentID, "10.3.0.32/28", 0)
			} else {
				commitPreviewPoolTestChange(t, store, ordinary, true)
				commitPreviewPoolTestChange(t, store, preview, false)
				_, err = planner.PreparePreviewPool(t.Context(), root, pool, 0)
			}
			assertPreviewPoolConflict(t, err)
		})
	}
}

func TestPreviewLeaseRetainsCIDRUntilExactEnvironmentDeletion(t *testing.T) {
	store := newMemoryHierarchyStore()
	store.revision = 1
	planner := networkreservations.NewPlanner(store)
	root := netip.MustParsePrefix("10.0.0.0/8")
	first := previewPoolTestOwner(1)
	second := first
	second.EnvironmentID, second.CreateTaskID, second.Generation = ids.New(
		ids.KindEnvironment,
	), ids.New(
		ids.KindTask,
	), 2
	pool := networkreservations.PreviewPoolReservation{
		TenantID: first.TenantID, ProjectID: first.ProjectID, CIDR: "10.3.0.0/28", Quota: 1,
	}
	preview, err := planner.PreparePreviewPool(t.Context(), root, pool, 0)
	if err != nil {
		t.Fatal(err)
	}
	commitPreviewPoolTestChange(t, store, preview, true)
	a := preparePreviewPoolTestAllocation(t, planner, root, first, pool.CIDR, pool.CIDR)
	b := preparePreviewPoolTestAllocation(t, planner, root, second, pool.CIDR, pool.CIDR)
	commitPreviewPoolTestChange(t, store, a, true)
	commitPreviewPoolTestChange(t, store, b, false)
	_, err = planner.PreparePreviewEnvironment(t.Context(), root, second, pool.CIDR, 0)
	assertPreviewPoolConflict(t, err)

	// Native removal may have released its own global reservation already.
	commitPreviewPoolTestChange(t, store, workqueue.Change{Mutations: []keyvalue.Mutation{
		previewPoolTestMutation(t, map[string]string{}),
	}}, true)
	deleteTaskID := ids.New(ids.KindTask)
	for _, outcome := range []workexecution.Outcome{workexecution.Failed, workexecution.Succeeded} {
		commitPreviewPoolTestChange(t, store, workqueue.Change{
			Mutations: previewPoolTestRemoval(t, first, deleteTaskID, outcome),
		}, true)
		_, err = planner.PreparePreviewEnvironment(t.Context(), root, second, pool.CIDR, 0)
		assertPreviewPoolConflict(t, err)
		if outcome == workexecution.Failed {
			_, err = planner.PreparePreviewLeaseRelease(t.Context(), first, deleteTaskID, 0)
			assertPreviewPoolConflict(t, err)
		}
	}
	lock := hierarchydeletion.HierarchyDeletionLockKey("environment", first.EnvironmentID)
	commitPreviewPoolTestChange(t, store, workqueue.Change{Mutations: []keyvalue.Mutation{
		{Key: lock, Type: keyvalue.MutationPut, Value: []byte("deletion still active")},
	}}, true)
	_, err = planner.PreparePreviewLeaseRelease(t.Context(), first, deleteTaskID, 0)
	assertPreviewPoolConflict(t, err)
	commitPreviewPoolTestChange(t, store, workqueue.Change{Mutations: []keyvalue.Mutation{
		{Key: lock, Type: keyvalue.MutationDelete},
	}}, true)
	released, err := planner.PreparePreviewLeaseRelease(t.Context(), first, deleteTaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	commitPreviewPoolTestChange(t, store, released, true)
	reused := preparePreviewPoolTestAllocation(t, planner, root, second, pool.CIDR, pool.CIDR)
	commitPreviewPoolTestChange(t, store, reused, true)
}

func TestPreviewDisableReleasesPoolOnlyAfterLastLeaseAndRemainsFenced(t *testing.T) {
	for _, reenable := range []bool{false, true} {
		t.Run(fmt.Sprintf("reenable=%t", reenable), func(t *testing.T) {
			ctx := t.Context()
			store := newMemoryHierarchyStore()
			store.revision = 1
			planner := networkreservations.NewPlanner(store)
			root := netip.MustParsePrefix("10.0.0.0/8")
			owner := previewPoolTestOwner(1)
			pool := networkreservations.PreviewPoolReservation{
				TenantID: owner.TenantID, ProjectID: owner.ProjectID, CIDR: "10.3.0.0/26", Quota: 2,
			}
			change, err := planner.PreparePreviewPool(ctx, root, pool, 0)
			if err != nil {
				t.Fatal(err)
			}
			commitPreviewPoolTestChange(t, store, change, true)
			commitPreviewPoolTestChange(
				t,
				store,
				preparePreviewPoolTestAllocation(t, planner, root, owner, pool.CIDR, "10.3.0.0/28"),
				true,
			)
			change, err = planner.PreparePreviewPoolDisable(ctx, owner.TenantID, owner.ProjectID, pool.CIDR, 0)
			if err != nil {
				t.Fatal(err)
			}
			commitPreviewPoolTestChange(t, store, change, true)
			next := owner
			next.EnvironmentID, next.CreateTaskID, next.Generation = ids.New(
				ids.KindEnvironment,
			), ids.New(
				ids.KindTask,
			), 2
			_, err = planner.PreparePreviewEnvironment(ctx, root, next, pool.CIDR, 0)
			assertPreviewPoolConflict(t, err)
			_, err = planner.GuardOrdinaryEnvironmentPool(ctx, next.EnvironmentID, "10.3.0.32/28", 0)
			assertPreviewPoolConflict(t, err)
			deleteTask := ids.New(ids.KindTask)
			mutations := []keyvalue.Mutation{previewPoolTestMutation(t, map[string]string{})}
			mutations = append(mutations, previewPoolTestRemoval(t, owner, deleteTask, workexecution.Succeeded)...)
			commitPreviewPoolTestChange(t, store, workqueue.Change{Mutations: mutations}, true)
			release, err := planner.PreparePreviewLeaseRelease(ctx, owner, deleteTask, 0)
			if err != nil {
				t.Fatal(err)
			}
			if reenable {
				change, err := planner.PreparePreviewPool(ctx, root, pool, 0)
				if err != nil {
					t.Fatal(err)
				}
				commitPreviewPoolTestChange(t, store, change, true)
				commitPreviewPoolTestChange(t, store, release, false)
				release, err = planner.PreparePreviewLeaseRelease(ctx, owner, deleteTask, 0)
				if err != nil {
					t.Fatal(err)
				}
			}
			commitPreviewPoolTestChange(t, store, release, true)
			_, err = planner.GuardOrdinaryEnvironmentPool(ctx, next.EnvironmentID, "10.3.0.32/28", 0)
			if reenable {
				assertPreviewPoolConflict(t, err)
			} else if err != nil {
				t.Fatalf("last exact cleanup did not release the disabled preview CIDR: %v", err)
			}
		})
	}
}

func previewPoolTestOwner(generation uint64) networkreservations.PreviewLeaseIdentity {
	return networkreservations.PreviewLeaseIdentity{
		TenantID: ids.New(ids.KindTenant), ProjectID: ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment), CreateTaskID: ids.New(ids.KindTask),
		PreviewID: strings.Repeat("a", 64), Generation: generation,
	}
}

func previewPoolTestMutation(t *testing.T, reservations map[string]string) keyvalue.Mutation {
	t.Helper()
	value, err := recordcodec.Encode("environment_pool_registry", networkreservations.EnvironmentPoolRegistry{
		Reservations: reservations,
	})
	if err != nil {
		t.Fatal(err)
	}
	return keyvalue.Mutation{
		Key: networkreservations.EnvironmentPoolRegistryKey, Value: value, Type: keyvalue.MutationPut,
	}
}

func preparePreviewPoolTestAllocation(t *testing.T, planner *networkreservations.Planner,
	root netip.Prefix, owner networkreservations.PreviewLeaseIdentity, pool, expected string,
) workqueue.Change {
	t.Helper()
	allocation, err := planner.PreparePreviewEnvironment(t.Context(), root, owner, pool, 0)
	if err != nil {
		t.Fatal(err)
	}
	if allocation.Lease.NetworkPool != expected ||
		allocation.Environments.Record.Reservations[owner.EnvironmentID] != expected {
		t.Fatalf("unexpected preview allocation: %s", allocation.Lease.NetworkPool)
	}
	allocation.Authority.Conditions = append(
		allocation.Authority.Conditions,
		keyvalue.Condition{
			Key:         networkreservations.EnvironmentPoolRegistryKey,
			ModRevision: allocation.Environments.Revision,
		},
	)
	allocation.Authority.Mutations = append(allocation.Authority.Mutations,
		previewPoolTestMutation(t, allocation.Environments.Record.Reservations),
	)
	return allocation.Authority
}

func commitPreviewPoolTestChange(t *testing.T, store *memoryHierarchyStore, change workqueue.Change, want bool) {
	t.Helper()
	result, err := store.Transact(t.Context(), change.Conditions, change.Mutations)
	if err != nil || result.Succeeded != want {
		t.Fatalf("compare-and-swap succeeded=%v, wanted %v (error %v)", result.Succeeded, want, err)
	}
}

func assertPreviewPoolConflict(t *testing.T, err error) {
	t.Helper()
	kind, ok := errs.KindOf(err)
	if !ok || kind != errs.KindStateConflict {
		t.Fatalf("expected state conflict, got %v", err)
	}
}

func previewPoolTestRemoval(t *testing.T, owner networkreservations.PreviewLeaseIdentity,
	id string, outcome workexecution.Outcome,
) []keyvalue.Mutation {
	t.Helper()
	at := time.Now().UTC()
	retain := at.Add(time.Hour)
	task := workexecution.Task{
		ID: id, Actor: workexecution.SystemActor, Action: workexecution.ActionRemove,
		TargetID: owner.EnvironmentID, TargetName: "preview",
		Scope: workexecution.Scope{
			TenantID: owner.TenantID, ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID,
		},
		Intent:    workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Minute),
		ExpectedItems: 1, PublicationComplete: true, Outcome: outcome, FinishedAt: &at, RetainUntil: &retain,
	}
	if outcome == workexecution.Failed {
		task.Progress.Failed = 1
	} else {
		task.Progress.Succeeded = 1
	}
	value, err := workqueue.EncodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	digest := strings.Repeat("a", 64)
	operationID := "del_" + strings.Repeat("a", 32)
	tombstone, err := hierarchydeletion.EncodeHierarchyDeletionRecord(hierarchydeletion.HierarchyDeletionTombstone{
		Schema: 1, TargetKind: hierarchydeletion.HierarchyDeletionTargetEnvironment, TargetID: owner.EnvironmentID,
		OperationKind: hierarchydeletion.HierarchyDeletionOperationEnvironment, OperationID: operationID, CurrentTaskID: id,
		Workspace: hierarchydeletion.HierarchyDeletionWorkspace{Type: "tenant", TenantID: owner.TenantID},
		Phase:     hierarchydeletion.HierarchyDeletionRetained, PlanDigest: &digest,
	}, hierarchydeletion.HierarchyDeletionLargeRecordBytes)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := hierarchydeletion.EncodeWorkSummary(hierarchydeletion.WorkSummary{
		TaskID: id, OperationID: operationID, PlanDigest: digest, ResultDigest: digest, Count: 1,
		Outcome: outcome, CompletedAt: at,
	})
	if err != nil {
		t.Fatal(err)
	}
	return []keyvalue.Mutation{
		{Key: workqueue.TaskKey(task.ID), Value: value, Type: keyvalue.MutationPut},
		{Key: hierarchydeletion.HierarchyDeletionTombstoneKey("environment", owner.EnvironmentID), Value: tombstone,
			Type: keyvalue.MutationPut},
		{Key: hierarchydeletion.WorkSummaryKey(id), Value: summary, Type: keyvalue.MutationPut},
	}
}
