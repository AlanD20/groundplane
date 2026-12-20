package backingchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresRollbackZeroEffectCancellationAndInterruption(t *testing.T) {
	tests := []struct {
		name      string
		interrupt bool
		start     bool
	}{
		{name: "cancel before assignment"},
		{name: "replace unstarted executor", interrupt: true},
		{name: "replace running executor before grant", interrupt: true, start: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := newRollbackZeroEffectFixture(t)
			ctx := t.Context()
			at := fixture.at.Add(3 * time.Second)
			failure := workexecution.Cancelled
			if tt.interrupt {
				fixture.completeInterrupted(t, at, tt.start)
				failure = workexecution.Failed
			} else {
				fixture.cancelUnassigned(t, at)
			}
			queue := fixture.repository.work
			finished, err := queue.ReadFinishedWork(ctx, fixture.ref.TaskID)
			if err != nil {
				t.Fatal(err)
			}
			proved, err := fixture.repository.PreparePostgresRollbackNoEffectTaskFinish(ctx, finished)
			if err != nil {
				t.Fatal(err)
			}
			public, err := queue.PrepareTaskFinish(ctx, finished.Task, at.Add(4*time.Second), at.Add(time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			joined, err := workqueue.JoinChanges(proved, public)
			if err != nil {
				t.Fatal(err)
			}
			grantKey := postgresRollbackFenceGrantKey(fixture.ref.WorkID)
			fixture.store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: grantKey, Value: []byte("competing effect grant"),
			}}})
			if result, err := fixture.store.Transact(ctx, joined.Conditions, joined.Mutations); err != nil ||
				result.Succeeded {
				t.Fatalf("no-effect finish raced through a first grant: %+v, %v", result, err)
			}
			fixture.requirePins(t, true)
			fixture.requireLocks(t, !tt.interrupt, 0)
			fresh, err := queue.ReadFinishedWork(ctx, fixture.ref.TaskID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fixture.repository.PreparePostgresRollbackNoEffectTaskFinish(ctx, fresh); err == nil {
				t.Fatal("effect grant was interpreted as proof of no effects")
			}
			fixture.store.commit(
				t,
				workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: grantKey}}},
			)
			published := fixture.store.commit(t, joined)
			fixture.requirePins(t, false)
			lockRelease := published
			if tt.interrupt {
				lockRelease = finished.Items[0].Revision
			}
			fixture.requireLocks(t, false, lockRelease)
			task, _, err := queue.ReadTask(ctx, fixture.ref.TaskID, published)
			if err != nil || task.Task.Outcome != failure || task.Task.FinishedAt == nil {
				t.Fatalf("public rollback Task did not settle as %s: %#v, %v", failure, task, err)
			}
		})
	}
}

type rollbackZeroEffectFixture struct {
	store        *rollbackZeroEffectStore
	repository   *Repository
	ref          AttemptRef
	at           time.Time
	pinKeys      []string
	environments []string
}

func newRollbackZeroEffectFixture(t *testing.T) *rollbackZeroEffectFixture {
	t.Helper()
	ctx := t.Context()
	store := &rollbackZeroEffectStore{&mvccStore{records: map[string][]keyvalue.KeyValue{}}}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	archive := testInput("8")
	source, progress := postgresRollbackFenceFixture(t, change.Plan{ID: ids.New(ids.KindPlan),
		BackingProject: ids.New(
			ids.KindProject,
		), Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Operation: change.RestoreInstance, RecoveryPoint: ids.New(ids.KindRecoveryPoint), CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput: testInput("9"), Consumers: testInput("7"), RestoreArtifact: &archive}, at)
	forward := source.Forward
	owner, consumer := seedLockHierarchy(t, store.mvccStore, forward, at)
	scope := workexecution.Scope{ProjectID: forward.BackingProject, EnvironmentID: forward.Environment}
	sourceTask := workexecution.Task{
		ID:                  ids.New(ids.KindTask),
		Actor:               workexecution.OperatorActor,
		Action:              workexecution.ActionRestore,
		TargetID:            scope.ProjectID,
		Scope:               scope,
		Intent:              source.Plan.ForwardPlan,
		ExpectedItems:       1,
		PublicationComplete: true,
		Progress: workexecution.Progress{
			Succeeded: 1,
		},
		CreatedAt: at.Add(-time.Hour),
		UpdatedAt: at.Add(-time.Minute),
		Deadline:  at.Add(time.Hour),
	}
	sourceTask, err = workexecution.CompleteTask(sourceTask, at.Add(-time.Minute), at.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := workqueue.EncodeTask(sourceTask)
	if err != nil {
		t.Fatal(err)
	}
	sourceRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: workqueue.TaskKey(sourceTask.ID), Value: raw,
	}}})
	acceptedInput := testInput("7")
	pending := workexecution.Task{
		ID:             ids.New(ids.KindTask),
		Actor:          workexecution.OperatorActor,
		Action:         workexecution.ActionRollback,
		TargetID:       scope.ProjectID,
		Scope:          scope,
		AcceptedIntent: &acceptedInput,
		CreatedAt:      at,
		UpdatedAt:      at,
		Deadline:       at.Add(time.Hour),
	}
	accepted := publishRollbackZeroEffectAccepted(t, store, repository.work, pending)
	task := workexecution.CloneTask(pending)
	task.Intent, task.ExpectedItems = progress.Plan, 1
	executor := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	workID := ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "backing-instance-rollback")
	item := workexecution.Item{
		ID:        workID,
		TaskID:    task.ID,
		Operation: workexecution.BackingChange,
		TargetID:  forward.Service,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: executor.HostID},
		Claims: []workexecution.Claim{
			{ScopeID: forward.Service},
			{ScopeID: scope.EnvironmentID},
			{ScopeID: consumer.EnvironmentID},
		},
		Input:     &task.Intent,
		Phase:     workexecution.Ready,
		Cleanup:   workexecution.CleanupNone,
		CreatedAt: at,
		UpdatedAt: at,
		Deadline:  task.Deadline,
	}
	locks, captured, err := repository.preparePostgresRollbackLocks(
		ctx,
		task,
		map[string]workexecution.Scope{
			scope.EnvironmentID:    scope,
			consumer.EnvironmentID: consumer,
		},
		store.revision,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	reservations, err := workqueue.PrepareAcceptedBackingTaskReservation(
		accepted,
		task,
		[]workexecution.Scope{consumer},
	)
	if err != nil {
		t.Fatal(err)
	}
	pins, err := workqueue.PrepareBackingRollbackRetention(
		workqueue.TaskSnapshot{Task: sourceTask, Revision: sourceRevision},
		accepted,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	promotion, err := repository.work.PrepareAcceptedTaskPromotion(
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
	forwardRef := AttemptRef{
		TaskID:    sourceTask.ID,
		WorkID:    ids.New(ids.KindWorkItem),
		AttemptID: ids.New(ids.KindAttempt),
		Executor:  executor,
	}
	raw, err = encode(
		postgresRollbackStateKind,
		storedPostgresRollback{TaskID: task.ID, WorkID: workID, Forward: forwardRef,
			Plan: source.Plan, Progress: progress, Locks: captured, OwnerGuards: owner.Conditions},
	)
	if err != nil {
		t.Fatal(err)
	}
	stateKey := postgresRollbackStateKey(workID)
	state := workqueue.Change{Conditions: []keyvalue.Condition{{Key: stateKey}}, Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: stateKey, Value: raw,
	}}}
	joined, err := workqueue.JoinChanges(promotion, locks, reservations, pins, state)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, joined)
	for _, mutation := range joined.Mutations {
		markFixtureFirstVersion(store.mvccStore, mutation.Key)
	}
	return &rollbackZeroEffectFixture{store: store, repository: repository,
		ref: AttemptRef{TaskID: task.ID, WorkID: workID, Executor: executor}, at: at,
		pinKeys: []string{
			pins.Mutations[0].Key,
			pins.Mutations[1].Key,
		}, environments: []string{scope.EnvironmentID, consumer.EnvironmentID}}
}

func publishRollbackZeroEffectAccepted(
	t *testing.T,
	store *rollbackZeroEffectStore,
	queue *workqueue.Repository,
	task workexecution.Task,
) workqueue.TaskSnapshot {
	t.Helper()
	ciphertext := []byte("fixture rollback intent")
	digest := sha256.Sum256(ciphertext)
	marker := idempotency.IdempotencyMarker{
		Kind:   idempotency.IdempotencyMarkerTask,
		State:  idempotency.IdempotencyMarkerPending,
		TaskID: task.ID,
		Locator: idempotency.IdempotencyLocator{Method: http.MethodPost, ScopeKind: idempotency.IdempotencyScopeProject,
			ScopeID: task.Scope.ProjectID, Route: "/backing-services/{project_id}/restores/{task_id}/rollback", Key: "zero-effect-fixture"},
		Intent: idempotency.ProtectedIntentRecord{EnvelopeVersion: 1, Cipher: "age-x25519", DigestAlgorithm: "sha256",
			Ciphertext: ciphertext, CiphertextDigest: hex.EncodeToString(digest[:])},
		Response: idempotency.IdempotencyResponse{Status: http.StatusAccepted, ContentKind: "application/json",
			Body: []byte(fmt.Sprintf(`{"task_id":%q}`, task.ID))},
		CreatedAt: task.CreatedAt,
		UpdatedAt: task.CreatedAt,
	}
	value, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	key, err := idempotency.IdempotencyMarkerKey(marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	acceptance, err := queue.PrepareAcceptedTask(t.Context(), task, marker)
	if err != nil {
		t.Fatal(err)
	}
	combined, err := workqueue.JoinChanges(acceptance, workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}})
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, combined)
	return workqueue.TaskSnapshot{Task: task, Revision: revision}
}

func (fixture *rollbackZeroEffectFixture) cancelUnassigned(t *testing.T, at time.Time) {
	t.Helper()
	ctx, queue := t.Context(), fixture.repository.work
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
	revoke, err := workqueue.PrepareRevocation(view.Task, view.Item, workexecution.Cancelled, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	fixture.store.commit(t, revoke)
	if sealed, err := queue.SealRevocationResult(ctx, fixture.ref.TaskID, at.Add(2*time.Second)); !sealed ||
		err != nil {
		t.Fatalf("seal unassigned rollback revocation: %t, %v", sealed, err)
	}
}

func (fixture *rollbackZeroEffectFixture) completeInterrupted(t *testing.T, at time.Time, start bool) {
	t.Helper()
	ctx, queue := t.Context(), fixture.repository.work
	executor := workqueue.ExecutorRecord{Identity: fixture.ref.Executor, ProcessGeneration: [16]byte{1},
		Ready: true, Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
		Operations: []workexecution.Operation{workexecution.BackingChange}}
	fixture.seedExecutor(t, executor)
	placement := workexecution.Placement{HostID: fixture.ref.Executor.HostID, Executor: workexecution.Agent}
	entries, err := queue.ScanReady(ctx, placement, "")
	if err != nil || len(entries.Entries) != 1 {
		t.Fatalf("scan ready rollback fixture: %+v, %v", entries, err)
	}
	work, err := queue.ReadCandidate(ctx, entries.Entries[0], fixture.ref.Executor, at, nil)
	if err != nil || work.Wait != nil {
		t.Fatalf("claim native rollback fixture: %+v, %v", work.Wait, err)
	}
	assignment := work.Assignment
	assignment.AttemptID, assignment.At, assignment.Deadline = ids.New(ids.KindAttempt), at, fixture.at.Add(time.Hour)
	assigned, attempt, err := workqueue.PrepareAssignment(assignment)
	if err != nil {
		t.Fatal(err)
	}
	fixture.ref.AttemptID = attempt.ID
	revision := fixture.store.commit(t, assigned)
	if start {
		view, err := queue.ReadResumeAt(
			ctx,
			fixture.ref.TaskID,
			fixture.ref.WorkID,
			attempt.ID,
			fixture.ref.Executor,
			revision,
		)
		if err != nil {
			t.Fatal(err)
		}
		current, err := queue.ReadExecutor(ctx, placement)
		if err != nil {
			t.Fatal(err)
		}
		started, err := workqueue.PrepareStart(
			view.Work.Task,
			view.Work.Item,
			view.Attempt,
			current,
			at.Add(time.Millisecond),
		)
		if err != nil {
			t.Fatal(err)
		}
		revision = fixture.store.commit(t, started)
	}
	if _, err := fixture.repository.PreparePostgresRollbackInterruptedBeforeGrant(ctx, fixture.ref, revision, fixture.ref.Executor, at); err == nil {
		t.Fatal("original live executor could release its rollback")
	}
	executor.Identity.Generation++
	executor.ProcessGeneration[0]++
	fixture.seedExecutor(t, executor)
	// A replaced Agent can account for an ungranted Task even if the
	// original working configuration is no longer eligible to start.
	projectKey := hierarchy.ProjectKey(assignment.Task.Task.Scope.ProjectID)
	project := fixture.store.at(projectKey, fixture.store.revision)
	fixture.store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: projectKey, Value: project.Value,
	}}})
	prepared, err := fixture.repository.PreparePostgresRollbackInterruptedBeforeGrant(
		ctx,
		fixture.ref,
		fixture.store.revision,
		executor.Identity,
		at.Add(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	competing := &rollbackZeroEffectStore{
		&mvccStore{records: maps.Clone(fixture.store.records), revision: fixture.store.revision},
	}
	grantKey := postgresRollbackFenceGrantKey(fixture.ref.WorkID)
	competing.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: grantKey, Value: []byte("competing effect grant"),
	}}})
	if result, err := competing.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
		result.Succeeded ||
		competing.at(postgresRollbackInterruptedKey(fixture.ref), competing.revision) != nil {
		t.Fatalf("interruption published proof despite competing effect authority: %+v, %v", result, err)
	}
	for _, id := range fixture.environments {
		if competing.at(hierarchy.EnvironmentOperationLockKey(id), competing.revision) == nil {
			t.Fatal("interruption released a lock after another effect grant")
		}
	}
	committed := fixture.store.commit(t, prepared.Change)
	proofKey := postgresRollbackInterruptedKey(fixture.ref)
	markFixtureFirstVersion(fixture.store.mvccStore, proofKey)
	replay, err := fixture.repository.PreparePostgresRollbackInterruptedBeforeGrant(ctx, fixture.ref, committed,
		executor.Identity, at.Add(2*time.Second))
	if err != nil || replay.ReplayRevision != committed || len(replay.Change.Mutations) != 0 {
		t.Fatalf("interrupted rollback replay did not reopen exact terminal proof: %+v, %v", replay, err)
	}
	fixture.requirePins(t, true)
	fixture.requireLocks(t, false, committed)
}

func (fixture *rollbackZeroEffectFixture) seedExecutor(t *testing.T, executor workqueue.ExecutorRecord) {
	t.Helper()
	raw, err := workqueue.EncodeExecutor(executor)
	if err != nil {
		t.Fatal(err)
	}
	fixture.store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: workqueue.ExecutorKey(executor.Identity), Value: raw,
	}}})
}

func (fixture *rollbackZeroEffectFixture) requirePins(t *testing.T, present bool) {
	t.Helper()
	for _, key := range fixture.pinKeys {
		if (fixture.store.at(key, fixture.store.revision) != nil) != present {
			t.Fatalf("rollback pin %s does not have expected presence %t", key, present)
		}
	}
}

func (fixture *rollbackZeroEffectFixture) requireLocks(t *testing.T, present bool, expectedEpoch int64) {
	t.Helper()
	for _, id := range fixture.environments {
		lock := fixture.store.at(hierarchy.EnvironmentOperationLockKey(id), fixture.store.revision)
		epoch := fixture.store.at(hierarchy.EnvironmentMutationEpochKey(id), fixture.store.revision)
		if (lock != nil) != present || expectedEpoch != 0 && (epoch == nil || epoch.ModRevision != expectedEpoch) {
			t.Fatalf("rollback lost original lock/epoch atomicity for %s", id)
		}
	}
}

type rollbackZeroEffectStore struct {
	*mvccStore
}

func (store *rollbackZeroEffectStore) MeasureTransaction(_ context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionBudget, error) {
	budget := keyvalue.TransactionBudget{Operations: len(conditions) + len(mutations)}
	for _, condition := range conditions {
		budget.Bytes += len(condition.Key)
	}
	for _, mutation := range mutations {
		budget.Bytes += len(mutation.Key) + len(mutation.Value)
	}
	return budget, nil
}

func (store *rollbackZeroEffectStore) Range(
	_ context.Context,
	request keyvalue.RangeRequest,
) (*keyvalue.RangeResult, error) {
	revision := request.Revision
	if revision == 0 {
		revision = store.revision
	}
	keys := make([]string, 0, len(store.records))
	for key := range store.records {
		if strings.HasPrefix(key, request.Prefix) && key > request.StartExclusive && store.at(key, revision) != nil {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	more := int64(len(keys)) > request.Limit
	if more {
		keys = keys[:request.Limit]
	}
	result := &keyvalue.RangeResult{ReadRevision: revision, ResponseRevision: store.revision, More: more}
	for _, key := range keys {
		result.Values = append(result.Values, *store.at(key, revision))
	}
	return result, nil
}
