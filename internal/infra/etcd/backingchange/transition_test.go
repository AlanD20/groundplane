package backingchange

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BAK-24: grant/receipt replay keeps the original committed revisions, even
// after another effect starts. Checkpoint and operation progress move together.
func TestCutoverPublicationAndReplayShareNativeCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repository, ref, now := nativeCutoverFixture(t)
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, grant.Change)
	replayedGrant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now.Add(time.Second))
	if err != nil || replayedGrant.ReplayRevision != grantRevision || replayedGrant.Effect != grant.Effect ||
		len(replayedGrant.Change.Mutations) != 0 {
		t.Fatalf("replay grant: %#v, %v", replayedGrant, err)
	}
	report := Report{
		GrantRevision: grantRevision,
		Receipt: change.Receipt{Effect: grant.Effect, Proof: testInput("b"),
			Observed: change.RuntimeGeneration{Runtime: testInput("c"), VolumeID: grant.Effect.Target.VolumeID}},
	}
	wrong := report
	wrong.GrantRevision++
	if _, err := repository.PrepareReceipt(ctx, ref, store.revision, wrong, now.Add(time.Second)); err == nil {
		t.Fatal("receipt with the wrong grant revision was accepted")
	}
	prepared, err := repository.PrepareReceipt(ctx, ref, store.revision, report, now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	receiptRevision := store.commit(t, prepared.Change)
	if receiptRevision <= grantRevision {
		t.Fatal("receipt did not advance durable state")
	}
	stepTwo, err := repository.PrepareGrant(ctx, ref, store.revision, 2, now.Add(2*time.Second))
	if err != nil || stepTwo.Effect.Step != change.FenceOriginal {
		t.Fatalf("prepare next effect: %#v, %v", stepTwo, err)
	}
	currentRevision := store.commit(t, stepTwo.Change)
	replayedReceipt, err := repository.PrepareReceipt(ctx, ref, store.revision, report, now.Add(3*time.Second))
	if err != nil || replayedReceipt.ReplayRevision != receiptRevision || len(replayedReceipt.Change.Mutations) != 0 {
		t.Fatalf("replay past receipt: %#v, %v", replayedReceipt, err)
	}
	changed := report
	changed.Receipt.Proof = testInput("d")
	if _, err := repository.PrepareReceipt(ctx, ref, store.revision, changed, now.Add(3*time.Second)); err == nil {
		t.Fatal("changed evidence replaced an already accepted receipt")
	}
	snapshot, err := repository.Read(ctx, ref, store.revision)
	if err != nil || snapshot.Revision != currentRevision || len(snapshot.Cutover.Receipts) != 1 ||
		snapshot.Cutover.Pending == nil || *snapshot.Cutover.Pending != stepTwo.Effect {
		t.Fatalf("reopen active state: %#v, %v", snapshot, err)
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationDelete, Key: workqueue.CheckpointKey(ref.AttemptID),
	}}})
	if _, err := repository.Read(ctx, ref, store.revision); err == nil {
		t.Fatal("operation progress was accepted after losing its matching native checkpoint")
	}
}

// BAK-24: the controller must compare the exact owner and active attempt when
// granting another effect. A historical MVCC prepare must lose the live CAS.
func TestCutoverGrantFencesChangedOwnerAndNativeAttempt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, target := range []string{"owner", "attempt"} {
		t.Run(target, func(t *testing.T) {
			store, repository, ref, now := nativeCutoverFixture(t)
			oldRevision := store.revision
			grant, err := repository.PrepareGrant(ctx, ref, oldRevision, 1, now)
			if err != nil {
				t.Fatal(err)
			}
			key := workqueue.AttemptKey(ref.AttemptID)
			if target == "owner" {
				snapshot, err := repository.Read(ctx, ref, oldRevision)
				if err != nil {
					t.Fatal(err)
				}
				key = hierarchy.ProjectKey(snapshot.Plan.BackingProject)
			}
			selected := store.at(key, oldRevision)
			store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: key, Value: selected.Value,
			}}})
			outcome, err := store.Transact(ctx, grant.Change.Conditions, grant.Change.Mutations)
			if err != nil || outcome.Succeeded || store.at(GrantKey(ref.WorkID, 1), store.revision) != nil ||
				store.at(workqueue.CheckpointKey(ref.AttemptID), store.revision) != nil {
				t.Fatalf("stale grant published effects: %#v, %v", outcome, err)
			}
		})
	}
}

func nativeCutoverFixture(t *testing.T) (*mvccStore, *Repository, AttemptRef, time.Time) {
	t.Helper()
	return nativeCutoverFixtureWithPublication(t, nil)
}

func nativeCutoverFixtureWithPublication(t *testing.T,
	configure func(time.Time, *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error),
	ownerSetup ...nativeCutoverOwnerSetup,
) (*mvccStore, *Repository, AttemptRef, time.Time) {
	t.Helper()
	store := &mvccStore{records: map[string][]keyvalue.KeyValue{}}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	artifact := testInput("d")
	absence := testInput("a")
	plan := change.Plan{
		ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject), Environment: ids.New(ids.KindEnvironment),
		Service: ids.New(ids.KindService), Operation: change.RestoreInstance, Mode: change.Managed, EndpointEpoch: 5,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		), PriorVolume: ids.New(ids.KindVolume), CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput: testInput("e"), RestoreArtifact: &artifact, Consumers: testInput("f"), PriorAbsence: &absence,
	}
	var extra func(workexecution.Task, workexecution.Item) (workqueue.Change, error)
	if configure != nil {
		extra = configure(now, &plan)
	}
	approved, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	owner, consumerScope := seedLockHierarchy(t, store, plan, now)
	for _, seed := range ownerSetup {
		seed(store, &owner, plan, now)
	}
	action := workexecution.ActionRestore
	if plan.Operation == change.ChangeRuntime {
		action = workexecution.ActionUpdate
	}
	task := workexecution.Task{
		ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor, Action: action,
		TargetID: plan.BackingProject, Scope: workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
		Intent: approved, ExpectedItems: 1, CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Hour),
	}
	acceptance := testInput("a")
	task.AcceptedIntent = &acceptance
	accepted := workexecution.CloneTask(task)
	accepted.Intent, accepted.ExpectedItems = workexecution.Input{}, 0
	acceptedRaw, err := workqueue.EncodeTask(accepted)
	if err != nil {
		t.Fatal(err)
	}
	acceptedRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: workqueue.TaskKey(task.ID), Value: acceptedRaw,
	}}})
	reservation, err := workqueue.PrepareAcceptedBackingTaskReservation(
		workqueue.TaskSnapshot{Task: accepted, Revision: acceptedRevision}, task, []workexecution.Scope{consumerScope},
	)
	if err != nil {
		t.Fatal(err)
	}
	executor := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	item := workexecution.Item{
		ID: ids.New(ids.KindWorkItem), TaskID: task.ID, Operation: workexecution.BackingChange, TargetID: plan.Service,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: executor.HostID},
		Claims:    []workexecution.Claim{{ScopeID: plan.Environment}, {ScopeID: plan.Service}},
		Input:     &approved, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone, CreatedAt: now, UpdatedAt: now, Deadline: task.Deadline,
	}
	lock := backupruntime.BackupOperationLockRecord{OperationID: ids.New(ids.KindOperation), TaskID: task.ID,
		Kind: backupruntime.BackupOperationBackingChange, CreatedAt: now, UpdatedAt: now}
	var locks []backupruntime.BackupOperationLockRecord
	for _, environmentID := range []string{plan.Environment, consumerScope.EnvironmentID} {
		lock.EnvironmentID = environmentID
		locks = append(locks, lock)
	}
	slices.SortFunc(locks, func(a, b backupruntime.BackupOperationLockRecord) int {
		return strings.Compare(a.EnvironmentID, b.EnvironmentID)
	})
	publication, err := PreparePublication(owner, task, item, plan, approved, locks)
	if err != nil {
		t.Fatal(err)
	}
	publication, err = workqueue.JoinChanges(publication, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if extra != nil {
		change, err := extra(task, item)
		if err != nil {
			t.Fatal(err)
		}
		publication, err = workqueue.JoinChanges(publication, change)
		if err != nil {
			t.Fatal(err)
		}
	}
	ref := AttemptRef{TaskID: task.ID, WorkID: item.ID, AttemptID: ids.New(ids.KindAttempt), Executor: executor}
	attempt := workexecution.Attempt{
		ID: ref.AttemptID, TaskID: task.ID, WorkItemID: item.ID, Number: 1, Executor: executor,
		Direction: workexecution.Forward, Input: approved, AssignedAt: now, StartedAt: &now, Deadline: task.Deadline,
	}
	task.PublicationComplete, task.Progress = true, workexecution.Progress{Running: 1}
	item.Phase, item.AttemptNumber, item.ActiveAttemptID = workexecution.Running, 1, ref.AttemptID
	seed := func(key string, raw []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("encode native fixture %s: %v", key, err)
		}
		publication.Mutations = append(
			publication.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw},
		)
	}
	if plan.Operation == change.ChangeRuntime {
		for _, lock := range locks {
			raw, err := backupruntime.EncodeEnvironmentMutationEpochRecord(
				backupruntime.EnvironmentMutationEpochRecord{EnvironmentID: lock.EnvironmentID},
			)
			seed(hierarchy.EnvironmentMutationEpochKey(lock.EnvironmentID), raw, err)
		}
	}
	raw, err := workqueue.EncodeTask(task)
	seed(workqueue.TaskKey(task.ID), raw, err)
	raw, err = workqueue.EncodeItem(item)
	seed(workqueue.ItemKey(item.ID), raw, err)
	raw, err = workqueue.EncodeAttempt(attempt)
	seed(workqueue.AttemptKey(attempt.ID), raw, err)
	raw, err = workqueue.EncodeExecutor(workqueue.ExecutorRecord{
		Identity: executor, ProcessGeneration: [16]byte{1}, Ready: true,
		Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1, Operations: []workexecution.Operation{workexecution.BackingChange},
	})
	seed(workqueue.ExecutorKey(executor), raw, err)
	claimOwner := workqueue.ClaimOwner{TaskID: task.ID, WorkItemID: item.ID}
	raw, err = recordcodec.Encode("execution_owner", claimOwner)
	seed(workqueue.TaskItemKey(task.ID, item.ID), raw, err)
	raw, err = recordcodec.Encode("execution_claim", claimOwner)
	for _, claim := range item.Claims {
		seed(workqueue.ClaimKey(claim), raw, err)
	}
	raw, err = recordcodec.Encode(
		"execution_slot",
		workqueue.Slot{TaskID: task.ID, WorkItemID: item.ID, AttemptID: ref.AttemptID},
	)
	seed(workqueue.SlotKey(executor, 0), raw, err)
	seed(workqueue.AttemptIndexKey(item.ID, attempt.Number), raw, err)
	raw, err = recordcodec.Encode("execution_host_effect", claimOwner)
	seed(workqueue.HostEffectKey(executor.HostID, item.ID), raw, err)
	store.commit(t, publication)
	return store, repository, ref, now
}

func testInput(digit string) workexecution.Input {
	return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(digit, 64)}
}

type mvccStore struct {
	revision int64
	records  map[string][]keyvalue.KeyValue
}

func (store *mvccStore) at(key string, revision int64) *keyvalue.KeyValue {
	versions := store.records[key]
	for index := len(versions) - 1; index >= 0; index-- {
		value := versions[index]
		if value.ModRevision <= revision {
			if value.Value == nil {
				return nil
			}
			value.Value = slices.Clone(value.Value)
			return &value
		}
	}
	return nil
}

func (store *mvccStore) GetMany(_ context.Context, request keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error) {
	revision := request.Revision
	if revision == 0 {
		revision = store.revision
	}
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for index, key := range request.Keys {
		values[index] = store.at(key, revision)
	}
	return &keyvalue.GetManyResult{Values: values, ReadRevision: revision, ResponseRevision: store.revision}, nil
}

func (store *mvccStore) Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error) {
	return nil, errs.New(errs.KindInternal, "unexpected range in fixed snapshot fixture")
}

func (store *mvccStore) MeasureTransaction(
	context.Context,
	[]keyvalue.Condition,
	[]keyvalue.Mutation,
) (keyvalue.TransactionBudget, error) {
	return keyvalue.TransactionBudget{}, errs.New(
		errs.KindInternal,
		"unexpected budget measurement in snapshot fixture",
	)
}

func (store *mvccStore) Transact(
	_ context.Context,
	conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	for _, condition := range conditions {
		if condition.Prefix {
			for key := range store.records {
				if strings.HasPrefix(key, condition.Key) && store.at(key, store.revision) != nil {
					return keyvalue.TransactionResult{Revision: store.revision}, nil
				}
			}
			continue
		}
		if !keyvalue.ConditionMatchesRead(condition, store.at(condition.Key, store.revision)) {
			return keyvalue.TransactionResult{Revision: store.revision}, nil
		}
	}
	store.revision++
	for _, mutation := range mutations {
		value := keyvalue.KeyValue{Key: mutation.Key, ModRevision: store.revision}
		if mutation.Type == keyvalue.MutationPut {
			value.Value = slices.Clone(mutation.Value)
		}
		store.records[mutation.Key] = append(store.records[mutation.Key], value)
	}
	return keyvalue.TransactionResult{Succeeded: true, Revision: store.revision}, nil
}

func (store *mvccStore) commit(t *testing.T, prepared workqueue.Change) int64 {
	t.Helper()
	result, err := store.Transact(context.Background(), prepared.Conditions, prepared.Mutations)
	if err != nil || !result.Succeeded {
		t.Fatalf("apply fixture transaction: %#v, %v", result, err)
	}
	return result.Revision
}
