package backingchange

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresRollbackRetention(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	task workqueue.TaskSnapshot,
	ref AttemptRef,
	retainedKey string,
	resources ...string,
) {
	t.Helper()
	ctx := t.Context()
	at := task.Task.RetainUntil.Add(time.Second)
	start, err := workqueue.PrepareCollection(task, at)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, start)
	task, _, err = repository.work.ReadTask(ctx, ref.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	view := workqueue.View{Task: task, Item: rollbackRetainedItem(t, store, ref), ReadRevision: store.revision}
	ready, guards, err := repository.PrepareRetention(ctx, view, at, false)
	if err != nil || !ready || len(guards.Mutations) != 0 {
		t.Fatalf("read completed rollback for attempt retirement: %v", err)
	}
	row := store.at(workqueue.AttemptKey(ref.AttemptID), view.ReadRevision)
	attempt, err := workqueue.DecodeAttempt(row.Value)
	if err != nil {
		t.Fatal(err)
	}
	retireAttempt, err := workqueue.PrepareAttemptCollection(task, view.Item,
		workqueue.AttemptSnapshot{Attempt: attempt, Revision: row.ModRevision})
	if err != nil {
		t.Fatal(err)
	}
	joined, err := workqueue.JoinChanges(guards, retireAttempt)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, joined)
	publicationKey := postgresRollbackPublicationKey(ref.WorkID)
	if store.at(publicationKey, store.revision) == nil ||
		store.at(postgresRollbackStateKey(ref.WorkID), store.revision) == nil {
		t.Fatal("attempt retirement removed the operation history before final Work retirement")
	}
	view.ReadRevision = store.revision
	ready, retire, err := repository.PrepareRetention(ctx, view, at, true)
	if err != nil || !ready {
		t.Fatalf("derive final rollback Work retirement: %v", err)
	}
	// The bounded fixture expands the single private ledger prefix. Its
	// simple MVCC transaction implementation otherwise only deletes exact keys.
	var deletes []keyvalue.Mutation
	for _, mutation := range retire.Mutations {
		if mutation.Type == keyvalue.MutationPut && mutation.Key == retainedKey {
			deletes = append(deletes, mutation)
			continue
		}
		if !mutation.Prefix || mutation.Type != keyvalue.MutationDelete {
			t.Fatalf("unexpected rollback ledger retirement mutation: %+v", mutation)
		}
		for key := range store.records {
			if strings.HasPrefix(key, mutation.Key) && store.at(key, store.revision) != nil {
				deletes = append(deletes, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key})
			}
		}
	}
	retire.Mutations = deletes
	retireWork, err := workqueue.PrepareWorkCollection(task, view.Item)
	if err != nil {
		t.Fatal(err)
	}
	joined, err = workqueue.JoinChanges(retire, retireWork)
	if err != nil {
		t.Fatal(err)
	}
	race := forkRollbackJoinedStore(store)
	putRollbackJoined(t, race, publicationKey, race.at(publicationKey, race.revision).Value)
	if result, err := race.Transact(ctx, joined.Conditions, joined.Mutations); err != nil || result.Succeeded {
		t.Fatalf("rollback history retirement ignored a changed publication: %+v, %v", result, err)
	}
	store.commit(t, joined)
	row = store.at(retainedKey, store.revision)
	owner, err := decode[PostgresRetainedPhysical](postgresRetainedPhysicalKind, row, retainedKey, store.revision)
	if err != nil || owner.RetainUntil == nil || !owner.RetainUntil.Equal(*task.Task.RetainUntil) ||
		owner.Runtime == nil ||
		owner.Fence == nil {
		t.Fatalf("operation retirement lost exact retained physical authority or Task deadline: %+v, %v", owner, err)
	}
	if len(resources) < 2 {
		t.Fatal("runtime and projection fixtures are required")
	}
	applied := store.at(resources[0], store.revision).Value
	runtime := store.at(resources[1], store.revision).Value
	if err := validatePostgresRetainedInactive(owner, runtime, applied); err != nil {
		t.Fatalf("review rejected the separate retired candidate: %v", err)
	}
	activeVolume := owner
	activeVolume.Volume = change.RetainedPredecessorVolume{ID: owner.ServingVolumeAtCutover, Key: "retained"}
	if err := validatePostgresRetainedInactive(activeVolume, runtime, applied); err == nil {
		t.Fatal("review admitted a retained volume that is currently serving")
	}
	activeContainer := owner
	changed := *owner.Runtime
	changed.ContainerID = strings.Repeat("a", 64)
	activeContainer.Runtime = &changed
	if err := validatePostgresRetainedInactive(activeContainer, runtime, applied); err == nil {
		t.Fatal("review admitted a retained container that is currently serving")
	}
	if store.at(publicationKey, store.revision) != nil ||
		store.at(workqueue.ItemKey(ref.WorkID), store.revision) != nil {
		t.Fatal("final collection retained rollback execution evidence")
	}
	for _, key := range resources {
		before, after := store.at(key, view.ReadRevision), store.at(key, store.revision)
		if before == nil || after == nil || before.ModRevision != after.ModRevision {
			t.Fatalf("rollback collection changed published resource %s", key)
		}
	}
}

func seedJoinedPostgresRetiredPhysical(
	t *testing.T,
	loaded postgresRollbackSnapshot,
	ref AttemptRef,
	terminal workexecution.Attempt,
) workqueue.Change {
	t.Helper()
	plan := loaded.source.Forward
	fence := loaded.serving.Request.Candidate
	target := loaded.source.OriginalRuntime.Target
	target.ContainerID, target.StartedAt, target.DataVolumeID, target.DataVolumeKey = fence.ContainerID, fence.StartedAt, plan.CandidateVolume, "candidate"
	retired, err := postgresRetainedOwnerPublication(
		PostgresRetainedPhysical{RetiredBy: ref, Action: workexecution.ActionRollback,
			ForwardTaskID: loaded.state.Forward.TaskID, ApprovedPlan: terminal.Input, ServingProof: *terminal.Result,
			FenceProof: loaded.state.Progress.Receipts[0].Proof, PublishedAt: *terminal.FinishedAt,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, ServiceID: plan.Service,
			VolumeDirectory: loaded.source.OriginalRuntime.AuthorizedVolumeDirectory, ServingVolumeAtCutover: plan.PriorVolume,
			Volume: change.RetainedPredecessorVolume{
				ID:  target.DataVolumeID,
				Key: target.DataVolumeKey,
			}, Runtime: &target, Fence: &fence,
			ArtifactSHA256: loaded.source.OriginalRuntime.AppliedArtifactSHA256},
	)
	if err != nil {
		t.Fatal(err)
	}
	return retired
}

func rollbackRetainedItem(t *testing.T, store *mvccStore, ref AttemptRef) workqueue.ItemSnapshot {
	t.Helper()
	row := store.at(workqueue.ItemKey(ref.WorkID), store.revision)
	item, err := workqueue.DecodeItem(row.Value)
	if err != nil {
		t.Fatal(err)
	}
	return workqueue.ItemSnapshot{Item: item, Revision: row.ModRevision}
}
