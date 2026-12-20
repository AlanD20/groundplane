package etcd

import (
	"context"
	"path"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const measureDistinctPostgresRestoreConsumers = "measure-distinct-consumer-environments"

func TestDirectPostgresPresentRestoreWithDistinctConsumerEnvironmentsFitsDownstreamBudget(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, true, false, measureDistinctPostgresRestoreConsumers)
}

func publishDistinctPostgresRestoreFixture(t *testing.T, store *memoryHierarchyStore, queue *workqueue.Repository,
	input BackingInstanceRestoreWorkInput, prepared PreparedBackingInstanceRestoreWork, promote workqueue.Change,
) (keyvalue.TransactionResult, error) {
	t.Helper()
	if input.Plan.PriorRuntime == nil || len(prepared.Item.Claims) != 4 {
		t.Fatal("expected the present primary and three Environment scopes plus the Backing Service")
	}
	publisher, err := workqueue.NewBackingRecoveryPublisher(testPostgresRestorePromotionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	budget, err := queue.Measure(t.Context(), promote, prepared.Authority)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("closed native promotion uses %d operations and %d bytes", budget.Operations, budget.Bytes)
	return publisher.Commit(t.Context(), workqueue.BackingInstanceRestorePreparationKind, input.Accepted,
		prepared.Task, prepared.Item, input.PreparedAt, promote, prepared.Authority)
}

func measurePostgresRestoreFixtureChange(t *testing.T, queue *workqueue.Repository, changes ...workqueue.Change) {
	t.Helper()
	budget, err := queue.Measure(t.Context(), changes...)
	if err != nil {
		t.Fatal(err)
	}
	var writes []string
	for _, change := range changes {
		for _, mutation := range change.Mutations {
			writes = append(writes, path.Base(mutation.Key))
		}
	}
	t.Logf(
		"ordinary native transaction uses %d operations and %d bytes for %v",
		budget.Operations,
		budget.Bytes,
		writes,
	)
	if !budget.Fits() {
		t.Fatal("downstream native stage exceeds the ordinary storage bounds")
	}
}

type testPostgresRestorePromotionStore struct{ *memoryHierarchyStore }

func (store testPostgresRestorePromotionStore) TransactBackingRecovery(
	ctx context.Context,
	conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	return store.Transact(ctx, conditions, mutations)
}

const measureDistinctPostgresRollbackConsumers = "measure-distinct-consumer-environments-rollback"

func distinctPostgresRestoreFixture(mode string) bool {
	return mode == measureDistinctPostgresRestoreConsumers || mode == measureDistinctPostgresRollbackConsumers
}

func TestDirectPostgresRollbackWithDistinctConsumerEnvironments(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, true, false, measureDistinctPostgresRollbackConsumers)
}

func verifyDistinctPostgresRollbackFixture(
	t *testing.T,
	store *memoryHierarchyStore,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	forwardTaskID, projectID, environmentID string,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	review, err := repository.ReadPostgresRollbackReview(ctx, projectID, forwardTaskID, ids.New(ids.KindPlan), true)
	if err != nil {
		t.Fatalf("read actual forward publication for rollback: %v", err)
	}
	approval := review.Approval
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: testBackupDigest}
	task := workexecution.Task{
		ID:             ids.New(ids.KindTask),
		Actor:          workexecution.OperatorActor,
		Action:         workexecution.ActionRollback,
		Scope:          workexecution.Scope{ProjectID: projectID, EnvironmentID: environmentID},
		TargetID:       projectID,
		TargetName:     "instance-restore",
		AcceptedIntent: &intent,
		CreatedAt:      at,
		UpdatedAt:      at,
		Deadline:       at.Add(time.Hour),
	}
	accepted := publishPostgresAcceptedRecoveryFixture(t, queue, task)
	prepared, err := repository.PrepareDirectPostgresRollbackWork(
		ctx,
		backupplanning.NewPlanner(store),
		accepted,
		forwardTaskID,
		approval,
		true,
		at.Add(time.Second),
	)
	if err != nil {
		t.Fatalf("prepare exact rollback native work: %v", err)
	}
	promote, err := queue.PrepareAcceptedTaskPromotion(
		ctx,
		accepted,
		prepared.Task,
		[]workexecution.Item{prepared.Item},
		nil,
		false,
		at.Add(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	budget, err := queue.Measure(ctx, promote, prepared.Authority)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("joined native rollback promotion uses %d operations and %d bytes", budget.Operations, budget.Bytes)
	if budget.Fits() {
		t.Fatal("fixture did not exercise the closed rollback promotion lane")
	}
	if saved, err := queue.Commit(ctx, promote, prepared.Authority); err == nil || saved.Succeeded {
		t.Fatal("ordinary work accepted the oversized rollback promotion")
	}
	publisher, err := workqueue.NewBackingRecoveryPublisher(testPostgresRestorePromotionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	commit := func(kind string, item workexecution.Item) (keyvalue.TransactionResult, error) {
		return publisher.Commit(
			ctx,
			kind,
			accepted,
			prepared.Task,
			item,
			at.Add(time.Second),
			promote,
			prepared.Authority,
		)
	}
	if saved, err := commit(workqueue.BackingInstanceRestorePreparationKind, prepared.Item); err == nil ||
		saved.Succeeded {
		t.Fatal("rollback passed the forward restoration publication contract")
	}
	wrong := prepared.Item
	wrong.ID = ids.New(ids.KindWorkItem)
	if saved, err := commit(workqueue.BackingInstanceRollbackPreparationKind, wrong); err == nil || saved.Succeeded {
		t.Fatal("rollback publication admitted substitute linked work")
	}
	if saved, err := commit(workqueue.BackingInstanceRollbackPreparationKind, prepared.Item); err != nil ||
		!saved.Succeeded {
		t.Fatalf("publish exact rollback native work: %+v %v", saved, err)
	}
	if saved, err := commit(workqueue.BackingInstanceRollbackPreparationKind, prepared.Item); err != nil ||
		saved.Succeeded {
		t.Fatalf("stale rollback promotion committed twice: %+v %v", saved, err)
	}
	verifyDistinctPostgresRollbackAssignmentAndFenceGrant(
		t,
		store,
		queue,
		repository,
		prepared.Item,
		at.Add(2*time.Second),
	)
}

func verifyDistinctPostgresRollbackAssignmentAndFenceGrant(
	t *testing.T,
	store *memoryHierarchyStore,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	item workexecution.Item,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	commit := func(changes ...workqueue.Change) int64 {
		t.Helper()
		measurePostgresRestoreFixtureChange(t, queue, changes...)
		result, err := queue.Commit(ctx, changes...)
		if err != nil || !result.Succeeded {
			t.Fatalf("commit native rollback transition: %+v %v", result, err)
		}
		return result.Revision
	}
	ready, err := queue.ScanReady(ctx, item.Placement, "")
	if err != nil || len(ready.Entries) != 1 {
		t.Fatalf("rollback did not become ready: %v", err)
	}
	current, err := queue.ReadExecutor(ctx, item.Placement)
	if err != nil {
		t.Fatal(err)
	}
	executor := current.Record.Identity
	if !current.Record.Ready {
		available, err := workqueue.PrepareAvailability(current, executor, true, current.Record.Capacity, nil)
		if err != nil {
			t.Fatal(err)
		}
		commit(available)
	}
	candidate, err := queue.ReadCandidate(ctx, ready.Entries[0], executor, at, nil)
	if err != nil || candidate.Wait != nil {
		t.Fatalf("rollback assignment could not claim its reservation: %#v %v", candidate.Wait, err)
	}
	assignment := candidate.Assignment
	assignment.AttemptID, assignment.At, assignment.Deadline = ids.New(ids.KindAttempt), at, item.Deadline
	assign, attempt, err := workqueue.PrepareAssignment(assignment)
	if err != nil {
		t.Fatal(err)
	}
	guarded, err := repository.ReadUnassignedAuthority(ctx, workqueue.View{
		Task: assignment.Task, Item: assignment.Item, ReadRevision: assignment.ReadRevision,
	}, true)
	if err != nil {
		t.Fatalf("read native unassigned rollback authority: %v", err)
	}
	unknown := ledger.StateKey(item.ID) + "/postgres-rollback/unrecognized-stage"
	injected := commit(workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: unknown}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: unknown, Value: []byte("competing effect authority")},
		},
	})
	if saved, err := queue.Commit(ctx, assign, guarded); err != nil || saved.Succeeded {
		t.Fatalf("unassigned rollback ignored a racing effect child: %+v %v", saved, err)
	}
	if _, err := repository.ReadUnassignedAuthority(ctx, workqueue.View{
		Task: assignment.Task, Item: assignment.Item, ReadRevision: injected,
	}, true); err == nil {
		t.Fatal("fresh read admitted an unknown rollback effect child")
	}
	commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: unknown, ModRevision: injected}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: unknown}}})
	assignedRevision := commit(assign, guarded)
	ref := ledger.AttemptRef{TaskID: item.TaskID, WorkID: item.ID, AttemptID: attempt.ID, Executor: executor}
	guards, err := repository.PrepareDirectPostgresRollbackStart(ctx, ref, assignedRevision)
	if err != nil {
		t.Fatal(err)
	}
	resume, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, assignedRevision)
	if err != nil {
		t.Fatal(err)
	}
	executorSnapshot, err := queue.ReadExecutor(ctx, item.Placement)
	if err != nil {
		t.Fatal(err)
	}
	start, err := workqueue.PrepareStart(
		resume.Work.Task,
		resume.Work.Item,
		resume.Attempt,
		executorSnapshot,
		at.Add(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	preview, err := queue.PreviewForwardConditions(ctx, resume.Work.Task.Task, resume.Work.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	startedRevision := commit(guards, start, workqueue.Change{Conditions: preview})
	material, err := repository.ReadDirectPostgresRollbackAssignment(ctx, ref, startedRevision)
	if err != nil || material.Stages.FenceGrantRevision != 0 || material.Attempt.StartedAt == nil {
		t.Fatalf("rollback Start did not retain preflight-only delivery: %v", err)
	}
	observedAt := at.Add(2 * time.Second)
	grant, err := repository.PrepareDirectPostgresRollbackFenceGrant(
		ctx,
		ref,
		startedRevision,
		ledger.PostgresRollbackPreflight{
			Original: material.OriginalFence, Serving: material.Serving.Candidate, ObservedAt: observedAt,
		},
		observedAt,
	)
	if err != nil {
		t.Fatalf("prepare exact two-Environment rollback fence authority: %v", err)
	}
	grantRevision := commit(grant.Change)
	serving, revision := verifyDistinctPostgresRollbackOriginalServing(
		t,
		repository,
		ref,
		material,
		grantRevision,
		observedAt,
		commit,
	)
	verifyDistinctPostgresRollbackSettlement(
		t,
		store,
		queue,
		repository,
		ref,
		serving,
		revision,
		observedAt.Add(15*time.Second),
	)
}
