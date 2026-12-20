package workqueue

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestBackingTaskReservationProtectsReviewedConsumersUntilSettled(t *testing.T) {
	ctx := t.Context()
	store := &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}
	queue := &Repository{store: &readAuthorizationStore{assignmentStore: store}}
	now := time.Date(2026, 11, 17, 21, 0, 0, 0, time.UTC)
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	accepted := TaskSnapshot{Revision: 1, Task: workexecution.Task{
		ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor, Action: workexecution.ActionRestore,
		TargetID: ids.New(ids.KindProject), TargetName: "backing",
		Scope: workexecution.Scope{
			ProjectID:     ids.New(ids.KindProject),
			EnvironmentID: ids.New(ids.KindEnvironment),
		},
		AcceptedIntent: &intent, CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Hour),
	}}
	prepared := accepted.Task
	prepared.Intent = workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	prepared.ExpectedItems = 1
	tenantID, projectID := ids.New(ids.KindTenant), ids.New(ids.KindProject)
	consumers := []workexecution.Scope{
		{TenantID: tenantID, ProjectID: projectID, EnvironmentID: ids.New(ids.KindEnvironment)},
		{TenantID: tenantID, ProjectID: projectID, EnvironmentID: ids.New(ids.KindEnvironment)},
	}
	primaryClaim := workexecution.Claim{ScopeID: prepared.Scope.EnvironmentID}
	consumerClaim := workexecution.Claim{ScopeID: consumers[0].EnvironmentID}
	taskKey := TaskKey(prepared.ID)
	raw, err := EncodeTask(accepted.Task)
	if err != nil {
		t.Fatal(err)
	}
	store.values[taskKey] = keyvalue.KeyValue{Key: taskKey, Value: raw, ModRevision: 1}
	change, err := PrepareAcceptedBackingTaskReservation(accepted, prepared, consumers)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	promoted, err := EncodeTask(prepared)
	if err != nil {
		t.Fatal(err)
	}
	change.Mutations = append(
		change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: taskKey, Value: promoted},
	)

	for _, key := range []string{
		deletions.TombstoneKey(string(deletions.DeletionTargetEnvironment), consumerClaim.ScopeID),
		deletions.TombstoneKey(string(deletions.DeletionTargetProject), projectID),
		deletions.TombstoneKey(string(deletions.DeletionTargetTenant), tenantID),
		TaskReservationKey(consumerClaim), ClaimKey(consumerClaim),
		environmentEffectKey(consumerClaim.ScopeID, ids.New(ids.KindWorkItem)),
	} {
		store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: 1, Value: []byte("competing effect")}
		result, err := queue.Commit(ctx, change)
		if err != nil || result.Succeeded || store.values[TaskReservationKey(primaryClaim)].ModRevision != 0 {
			t.Fatalf("competing %s admitted part of the Backing change: %+v/%v", key, result, err)
		}
		delete(store.values, key)
	}
	result, err := queue.Commit(ctx, change)
	if err != nil || !result.Succeeded {
		t.Fatalf("promote Backing Task and reserve scopes: %+v/%v", result, err)
	}
	ancestorKeys := []string{AncestorReservationPrefix(prepared.Scope.ProjectID) + prepared.ID,
		AncestorReservationPrefix(tenantID) + prepared.ID, AncestorReservationPrefix(projectID) + prepared.ID}
	for _, key := range ancestorKeys {
		if _, present := store.values[key]; !present {
			t.Fatalf("missing ancestor protection at %s", key)
		}
	}
	competitor := prepared
	competitor.ID, competitor.Scope = ids.New(ids.KindTask), consumers[0]
	ordinary, err := queue.readTaskReservations(ctx, competitor, result.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := taskReservationConditions(competitor, workexecution.Item{TaskID: competitor.ID}, ordinary); err == nil {
		t.Fatal("an ordinary consumer Task acquired a held Environment")
	} else if kind, ok := errs.KindOf(err); !ok || kind != errs.KindResourceInUse {
		t.Fatalf("ordinary consumer Task was not blocked by the Backing hold: %v", err)
	}
	all, err := queue.readBackingTaskReservations(ctx, prepared, result.Revision)
	if err != nil {
		t.Fatal(err)
	}
	item := workexecution.Item{TaskID: prepared.ID, Operation: workexecution.BackingChange}
	if conditions, err := taskReservationConditions(prepared, item, all); err != nil || len(conditions) != 4 {
		t.Fatalf("Backing assignment lost reviewed reservations: %#v/%v", conditions, err)
	}
	if _, err := taskReservationConditions(prepared, item, all[:1]); err == nil {
		t.Fatal("Backing assignment accepted primary-only reservation evidence")
	}

	prepared.PublicationComplete = true
	prepared.Progress.Assigned = 1
	snapshot := TaskSnapshot{Task: prepared, Revision: result.Revision}
	if _, err := queue.prepareTaskReservationRelease(ctx, snapshot); err == nil {
		t.Fatal("assignment permitted release of the Backing reservation")
	}
	snapshot.Task.Progress = workexecution.Progress{Succeeded: 1}
	ledgerKey := backingTaskReservationKey(prepared.ID)
	ledger := store.values[ledgerKey]
	delete(store.values, ledgerKey)
	if _, err := queue.prepareTaskReservationRelease(ctx, snapshot); err == nil {
		t.Fatal("release accepted missing consumer reservation authority")
	}
	store.values[ledgerKey] = ledger
	release, err := queue.prepareTaskReservationRelease(ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	consumerKey := TaskReservationKey(consumerClaim)
	consumer := store.values[consumerKey]
	stale := consumer
	stale.ModRevision++
	store.values[consumerKey] = stale
	if result, err := queue.Commit(ctx, release); err != nil || result.Succeeded {
		t.Fatalf("release accepted a changed consumer hold: %+v/%v", result, err)
	}
	store.values[consumerKey] = consumer
	if result, err := queue.Commit(ctx, release); err != nil || !result.Succeeded {
		t.Fatalf("release fully settled Backing Task: %+v/%v", result, err)
	}
	keys := append(ancestorKeys, ledgerKey, taskReservationIndexKey(prepared.ID), TaskReservationKey(primaryClaim))
	for _, scope := range consumers {
		keys = append(keys, TaskReservationKey(workexecution.Claim{ScopeID: scope.EnvironmentID}))
	}
	for _, key := range keys {
		if _, exists := store.values[key]; exists {
			t.Fatalf("settled Backing Task retained %s", key)
		}
	}
}
