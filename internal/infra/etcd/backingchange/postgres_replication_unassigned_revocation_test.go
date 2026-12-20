package backingchange

import (
	"net/netip"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestUnassignedPostgresRuntimeChangeRevocationRequiresStopAndNoEffects(t *testing.T) {
	store, repository, view, at := unassignedPostgresRuntimeChangeRevocationFixture(t)
	ctx := t.Context()
	if _, err := repository.ReadUnassignedPostgresRuntimeChangeRevocation(ctx, view, at); err == nil {
		t.Fatal("live unassigned Work was allowed to revoke without a stop")
	}
	if _, err := repository.ReadUnassignedPostgresRuntimeChangeRevocation(ctx, view, view.Item.Item.Deadline); err != nil {
		t.Fatalf("expired Work could not prove zero effects without an Agent: %v", err)
	}

	stoppedAt := at.Add(time.Second)
	stop, err := workqueue.PrepareStop(view.Task, workexecution.Cancelled, stoppedAt)
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, stop)
	view, err = repository.work.ReadWork(ctx, view.Task.Task.ID, view.Item.Item.ID, revision)
	if err != nil {
		t.Fatal(err)
	}
	guards, err := repository.ReadUnassignedPostgresRuntimeChangeRevocation(ctx, view, stoppedAt)
	if err != nil || len(guards.Mutations) != 0 {
		t.Fatalf("persisted stop could not reopen exact no-effect state: %v", err)
	}
	revoke, err := workqueue.PrepareRevocation(view.Task, view.Item, workexecution.Cancelled, stoppedAt)
	if err != nil {
		t.Fatal(err)
	}
	workID := view.Item.Item.ID
	for _, wrong := range []string{
		GrantKey(workID, 1),
		ReceiptKey(workID, 2),
		workqueue.AttemptIndexPrefix(workID) + "0000000001",
	} {
		mutated := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: wrong, Value: []byte("unexpected effect evidence"),
		}}})
		if result, err := repository.work.Commit(ctx, revoke, guards); err != nil || result.Succeeded {
			t.Fatalf("revocation ignored concurrent execution evidence %s: %+v %v", wrong, result, err)
		}
		latest := view
		latest.ReadRevision = mutated
		if _, err := repository.ReadUnassignedPostgresRuntimeChangeRevocation(ctx, latest, stoppedAt); err == nil {
			t.Fatalf("revocation opened a Work with existing execution evidence %s", wrong)
		}
		store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: wrong}}})
	}
	if result, err := repository.work.Commit(ctx, revoke, guards); err != nil || !result.Succeeded {
		t.Fatalf("conditionally verified no-effect Work could not revoke: %+v %v", result, err)
	}
	assertPostgresReplicationBridgeReservation(t, store.mvccStore, workID, true)
	if sealed, err := repository.work.SealRevocationResult(ctx, view.Task.Task.ID, stoppedAt); err != nil || !sealed {
		t.Fatalf("generic zero-attempt evidence did not seal: %v", err)
	}
	view, err = repository.work.ReadWork(ctx, view.Task.Task.ID, workID, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	finished := workqueue.FinishedWork{
		Task:         view.Task,
		Items:        []workqueue.ItemSnapshot{view.Item},
		ReadRevision: view.ReadRevision,
	}
	settlement, err := repository.PrepareInstanceTaskFinish(ctx, finished)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(settlement.Mutations)
	store.commit(t, settlement)
	assertPostgresReplicationBridgeReservation(t, store.mvccStore, workID, false)
}

func unassignedPostgresRuntimeChangeRevocationFixture(
	t *testing.T,
) (*rollbackZeroEffectStore, *Repository, workqueue.View, time.Time) {
	t.Helper()
	store := &rollbackZeroEffectStore{&mvccStore{records: map[string][]keyvalue.KeyValue{}}}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	prior := testInput("8")
	plan := change.Plan{
		ID:          ids.New(ids.KindPlan),
		Operation:   change.ChangeRuntime,
		Mode:        change.Direct,
		Maintenance: true,
		BackingProject: ids.New(
			ids.KindProject,
		),
		Environment:     ids.New(ids.KindEnvironment),
		Service:         ids.New(ids.KindService),
		PriorRuntime:    &prior,
		PriorVolume:     ids.New(ids.KindVolume),
		CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput:  testInput("2"),
		Consumers:       testInput("3"),
	}
	intent, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	task := workexecution.Task{
		ID:            ids.New(ids.KindTask),
		Actor:         workexecution.OperatorActor,
		Action:        workexecution.ActionUpdate,
		TargetID:      plan.BackingProject,
		Scope:         workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
		Intent:        intent,
		ExpectedItems: 1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Deadline:      now.Add(time.Hour),
	}
	acceptance := testInput("a")
	task.AcceptedIntent = &acceptance
	accepted := workexecution.CloneTask(task)
	accepted.Intent, accepted.ExpectedItems = workexecution.Input{}, 0
	acceptedRaw, err := workqueue.EncodeTask(accepted)
	if err != nil {
		t.Fatal(err)
	}
	owner, _ := seedLockHierarchy(t, store.mvccStore, plan, now)
	acceptedRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: workqueue.TaskKey(task.ID), Value: acceptedRaw}}})
	reserveTask, err := workqueue.PrepareAcceptedBackingTaskReservation(
		workqueue.TaskSnapshot{Task: accepted, Revision: acceptedRevision},
		task,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	item := workexecution.Item{
		ID:        ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "backing-postgres-runtime-change"),
		TaskID:    task.ID,
		Operation: workexecution.BackingChange,
		TargetID:  plan.Service,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost)},
		Input:     &intent,
		Claims:    []workexecution.Claim{{ScopeID: plan.Environment}, {ScopeID: plan.Service}},
		Phase:     workexecution.Ready,
		Cleanup:   workexecution.CleanupNone,
		CreatedAt: now,
		UpdatedAt: now,
		Deadline:  task.Deadline,
	}
	lock := backupruntime.BackupOperationLockRecord{
		EnvironmentID: plan.Environment,
		TaskID:        task.ID,
		OperationID:   ids.New(ids.KindOperation),
		Kind:          backupruntime.BackupOperationBackingChange,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	backing, err := PreparePublication(owner, task, item, plan, intent, []backupruntime.BackupOperationLockRecord{lock})
	if err != nil {
		t.Fatal(err)
	}
	allocator := networkreservations.NewPlanner(store)
	root := netip.MustParsePrefix("10.68.33.0/24")
	selection, err := allocator.ReviewPostgresReplicationBridge(
		t.Context(),
		root,
		ids.New(ids.KindNetwork),
		store.revision,
	)
	if err != nil {
		t.Fatal(err)
	}
	bridge, err := PreparePostgresReplicationBridgeReview(task, item, plan, selection.Topology)
	if err != nil {
		t.Fatal(err)
	}
	netReservation, err := allocator.PreparePostgresReplicationBridgeReservation(
		t.Context(),
		root,
		item.ID,
		selection.Topology,
		store.revision,
	)
	if err != nil {
		t.Fatal(err)
	}
	task.PublicationComplete, task.Progress = true, workexecution.Progress{Ready: 1}
	taskBytes, err := workqueue.EncodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	itemBytes, err := workqueue.EncodeItem(item)
	if err != nil {
		t.Fatal(err)
	}
	member, err := recordcodec.Encode("execution_owner", workqueue.ClaimOwner{TaskID: task.ID, WorkItemID: item.ID})
	if err != nil {
		t.Fatal(err)
	}
	work := workqueue.Change{Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: workqueue.TaskKey(task.ID), Value: taskBytes},
		{Type: keyvalue.MutationPut, Key: workqueue.ItemKey(item.ID), Value: itemBytes},
		{Type: keyvalue.MutationPut, Key: workqueue.TaskItemKey(task.ID, item.ID), Value: member},
	}}
	publication, err := workqueue.JoinChanges(backing, reserveTask, bridge, netReservation, work)
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, publication)
	for _, mutation := range publication.Mutations {
		markFixtureFirstVersion(store.mvccStore, mutation.Key)
	}
	view, err := repository.work.ReadWork(t.Context(), task.ID, item.ID, revision)
	if err != nil {
		t.Fatal(err)
	}
	return store, repository, view, now
}
