package workqueue

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestAcceptedReplayRetainsProtectedRequestAfterNativePromotion(t *testing.T) {
	ctx := t.Context()
	store := &readAuthorizationStore{
		assignmentStore: &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)},
	}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	scope := workexecution.Scope{ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment)}
	sealed := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	task := workexecution.Task{
		ID:             ids.New(ids.KindTask),
		Actor:          workexecution.OperatorActor,
		Action:         workexecution.ActionRestore,
		TargetID:       scope.ProjectID,
		TargetName:     "PostgreSQL",
		Scope:          scope,
		AcceptedIntent: &sealed,
		CreatedAt:      at,
		UpdatedAt:      at,
		Deadline:       at.Add(time.Hour),
	}
	marker := reservationTestMarker(task)
	marker.Locator.Route = "/backing-services/{project_id}/restores"
	marker.Locator.ScopeKind, marker.Locator.ScopeID = idempotency.IdempotencyScopeProject, scope.ProjectID
	markerKey, err := idempotency.IdempotencyMarkerKey(marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	markerBytes, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(markerBytes)
	accepted, err := repository.PrepareAcceptedTask(ctx, task, marker)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := repository.Commit(ctx, accepted, Change{Conditions: []keyvalue.Condition{{Key: markerKey}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: markerKey, Value: markerBytes}}})
	if err != nil || !receipt.Succeeded {
		t.Fatalf("publish accepted task and replay: %#v, %v", receipt, err)
	}
	for _, key := range []string{markerKey, replayBindingKey(task.ID)} {
		value := store.values[key]
		value.Version = 1 // The local CAS test store does not track etcd key versions.
		store.values[key] = value
	}
	prepared, now := task, at.Add(time.Second)
	prepared.ExpectedItems, prepared.UpdatedAt = 1, now
	prepared.Intent = workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	item := workexecution.Item{ID: ids.New(ids.KindWorkItem), TaskID: task.ID, Operation: workexecution.BackingChange,
		TargetID: ids.New(
			ids.KindService,
		), Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost)},
		Claims: []workexecution.Claim{{ScopeID: scope.EnvironmentID}}, Input: &prepared.Intent,
		Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone, CreatedAt: now, UpdatedAt: now, Deadline: prepared.Deadline}
	promotion, err := repository.PrepareAcceptedTaskPromotion(
		ctx,
		TaskSnapshot{Task: task, Revision: receipt.Revision},
		prepared,
		[]workexecution.Item{item},
		nil,
		false,
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	promoted, err := repository.Commit(ctx, promotion)
	if err != nil || !promoted.Succeeded {
		t.Fatalf("promote accepted task: %#v, %v", promoted, err)
	}
	snapshot, revision, err := repository.ReadTask(ctx, task.ID, promoted.Revision)
	if err != nil || snapshot.Task.Intent != prepared.Intent {
		t.Fatalf("load prepared native intent: %#v, %v", snapshot, err)
	}
	got, guards, err := repository.ReadAcceptedTaskReplay(ctx, snapshot, revision)
	if err != nil || got.TaskID != task.ID || got.Locator != marker.Locator ||
		!bytes.Equal(got.Intent.Ciphertext, marker.Intent.Ciphertext) ||
		!slices.Equal(guards, []keyvalue.Condition{{Key: TaskKey(task.ID), ModRevision: promoted.Revision},
			{
				Key:         replayBindingKey(task.ID),
				ModRevision: receipt.Revision,
			}, {Key: markerKey, ModRevision: receipt.Revision}}) {
		t.Fatalf("promoted task did not recover its original protected request and compares: %v", err)
	}
	defer clear(got.Intent.Ciphertext)
	forged := snapshot
	forged.Task.Intent.SHA256 = strings.Repeat("c", 64)
	if _, _, err := repository.ReadAcceptedTaskReplay(ctx, forged, revision); err == nil {
		t.Fatal("accepted replay ignored a substituted native Task intent")
	}
	marker.Intent.Ciphertext = []byte("different protected task intent")
	digest := sha256.Sum256(marker.Intent.Ciphertext)
	marker.Intent.CiphertextDigest = hex.EncodeToString(digest[:])
	changed, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	value := store.values[markerKey]
	value.Value = changed
	store.values[markerKey] = value
	if _, _, err := repository.ReadAcceptedTaskReplay(ctx, snapshot, revision); err == nil {
		t.Fatal("accepted replay accepted different ciphertext under the same protected scope and Task")
	}
}
