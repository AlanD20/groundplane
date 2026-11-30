package workqueue

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestPreviewTaskCollectionWaitsForExactGenerationRetirement(t *testing.T) {
	ctx := t.Context()
	store := &readAuthorizationStore{assignmentStore: &assignmentStore{
		revision: 1, values: make(map[string]keyvalue.KeyValue),
	}}
	queue, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	ownerKey := PreviewOwnerPrefix + strings.Repeat("a", 64)
	openKey := "/test/preview-open"
	put := func(key string, value []byte) keyvalue.Mutation {
		return keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value}
	}
	remove := func(key string) keyvalue.Mutation {
		return keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key}
	}
	commit := func(want bool, changes ...Change) int64 {
		t.Helper()
		result, err := queue.Commit(ctx, changes...)
		if err != nil || result.Succeeded != want {
			t.Fatalf("commit = %+v, %v, want applied=%v", result, err, want)
		}
		return result.Revision
	}
	opened := commit(true, Change{
		Conditions: []keyvalue.Condition{{Key: ownerKey}, {Key: openKey}},
		Mutations:  []keyvalue.Mutation{put(ownerKey, []byte{1}), put(openKey, []byte{1})},
	})
	owner := keyvalue.Condition{Key: ownerKey, ModRevision: opened}
	open := keyvalue.Condition{Key: openKey, ModRevision: opened}
	now := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	task := workexecution.Task{ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor,
		Action: workexecution.ActionUpdate, TargetID: ids.New(ids.KindHost), TargetName: "Public ingress",
		AcceptedIntent: &intent, CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Hour)}
	pin, err := PreparePreviewTaskRetention(task.ID, "public-ingress-apply", []keyvalue.Condition{owner, open})
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := queue.PrepareAcceptedTask(ctx, task, reservationTestMarker(task))
	if err != nil {
		t.Fatal(err)
	}
	acceptedOn := commit(true, accepted, pin, Change{Conditions: []keyvalue.Condition{open}})
	before := TaskSnapshot{Task: task, Revision: acceptedOn}

	// Closing an already accepted generation does not end its retention. A
	// pending publication can settle or fail after closing starts.
	commit(true, Change{Conditions: []keyvalue.Condition{open}, Mutations: []keyvalue.Mutation{remove(openKey)}})
	finished := now.Add(time.Second)
	expired := finished.Add(workexecution.TaskHistoryRetention)
	task.UpdatedAt, task.FinishedAt, task.RetainUntil = finished, &finished, &expired
	task.PublicationComplete, task.Outcome = true, workexecution.Failed
	terminal, err := taskChange(before, task)
	if err != nil {
		t.Fatal(err)
	}
	commit(true, terminal)
	current, _, err := queue.ReadTask(ctx, task.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	drafts, err := PrepareAcceptedPreparationCleanupComplete(current)
	if err != nil {
		t.Fatal(err)
	}
	commit(true, drafts)
	current, read, err := queue.ReadTask(ctx, task.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	begin, err := PrepareCollection(current, expired.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	commit(false, begin)
	if canCollect, err := queue.ReleasePreviewTaskRetention(ctx, current, read); err != nil || canCollect {
		t.Fatalf("closing owner released Task proof early: %v, %v", canCollect, err)
	}

	// Final retirement removes the old discovery row. Reopening the same PR
	// produces a new generation authority and cannot hold the old Task.
	commit(true, Change{Conditions: []keyvalue.Condition{owner}, Mutations: []keyvalue.Mutation{remove(ownerKey)}})
	commit(
		true,
		Change{
			Conditions: []keyvalue.Condition{{Key: ownerKey}},
			Mutations:  []keyvalue.Mutation{put(ownerKey, []byte{1})},
		},
	)
	current, read, err = queue.ReadTask(ctx, task.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if canCollect, err := queue.ReleasePreviewTaskRetention(ctx, current, read); err != nil || !canCollect {
		t.Fatalf("retired owner still holds collection: %v, %v", canCollect, err)
	}
	commit(true, begin)
	current, _, err = queue.ReadTask(ctx, task.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	finish, err := PrepareTaskCollection(current)
	if err != nil {
		t.Fatal(err)
	}
	commit(true, finish)
	if _, _, err := queue.ReadTask(ctx, task.ID, 0); err == nil {
		t.Fatal("released Task remained after ordinary collection")
	}
	// A stale writer cannot pin a collected ID to the new owner.
	commit(false, pin)
}
