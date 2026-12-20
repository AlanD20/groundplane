package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresRollbackEnableCheckpoint(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	view workqueue.ResumeView,
	state storedPostgresRollback,
	verified *storedPostgresRollbackOriginal,
	verifyRevision int64,
	fence *keyvalue.KeyValue,
	source PostgresRollbackSource,
) {
	t.Helper()
	ctx := t.Context()
	stateKey, verifiedKey := postgresRollbackStateKey(ref.WorkID), postgresRollbackOriginalKey(ref.WorkID)
	enableKey := postgresRollbackEnableOriginalKey(ref.WorkID)
	ownerKey := hierarchy.EnvironmentOperationLockKey(state.Locks[0].EnvironmentID)
	guards := []keyvalue.Condition{
		{Key: stateKey, ModRevision: verifyRevision},
		{Key: verifiedKey, ModRevision: verifyRevision},
		{
			Key:         fence.Key,
			ModRevision: fence.ModRevision,
		},
		{Key: enableKey},
		{Key: ownerKey, ModRevision: store.at(ownerKey, verifyRevision).ModRevision},
	}
	loaded := postgresRollbackSnapshot{view: view, state: state, stateRevision: verifyRevision,
		original: verified, originalRevision: verifyRevision}
	request := PostgresRollbackEnableOriginalRequest{VerifyRevision: verifyRevision, Observation: verified.Request}
	request.Observation.ObservedAt = verified.RecordedAt.Add(time.Second)
	at := request.Observation.ObservedAt.Add(time.Second)
	for _, alter := range []func(*PostgresRollbackEnableOriginalRequest){
		func(r *PostgresRollbackEnableOriginalRequest) { r.VerifyRevision-- },
		func(r *PostgresRollbackEnableOriginalRequest) { r.Observation.FenceRevision-- },
		func(r *PostgresRollbackEnableOriginalRequest) { r.Observation.OriginalImageID += "0" },
		func(r *PostgresRollbackEnableOriginalRequest) { r.Observation.OriginalArtifactSHA256 += "0" },
		func(r *PostgresRollbackEnableOriginalRequest) { r.Observation.Original.Storage.Inode++ },
		func(r *PostgresRollbackEnableOriginalRequest) { r.Observation.Candidate.RestartDisabled = false },
		func(r *PostgresRollbackEnableOriginalRequest) {
			r.Observation.ObservedAt = verified.RecordedAt.Add(-time.Nanosecond)
		},
	} {
		altered := request
		alter(&altered)
		if _, err := preparePostgresRollbackEnableGrant(loaded, ref, altered, at, guards); err == nil {
			t.Fatal("original start accepted a substituted stopped generation, verification or fence")
		}
	}
	if _, err := preparePostgresRollbackEnableGrant(loaded, ref, request, at.Add(postgresRollbackPreflightAge), guards); err == nil {
		t.Fatal("original start accepted an expired observation")
	}
	prepared, err := preparePostgresRollbackEnableGrant(loaded, ref, request, at, guards)
	if err != nil || prepared.ReplayRevision != 0 || prepared.Effect.Step != change.EnableOriginal ||
		prepared.Effect.After != state.Progress.Receipts[1].Proof {
		t.Fatalf("exact stopped pair did not authorize one original start: %+v, %v", prepared, err)
	}
	for _, raced := range []string{verifiedKey, ownerKey} {
		alternative := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		alternative.records[raced] = slices.Clone(alternative.records[raced])
		alternative.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: raced, Value: alternative.at(raced, alternative.revision).Value,
		}}})
		result, err := alternative.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations)
		if err != nil || result.Succeeded || alternative.at(enableKey, alternative.revision) != nil ||
			alternative.at(workqueue.CheckpointKey(ref.AttemptID), alternative.revision).ModRevision != verifyRevision {
			t.Fatalf("recreated %s authorized grant or changed the checkpoint: %#v, %v", raced, result, err)
		}
	}
	committed := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, enableKey)
	if replay, err := store.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
		replay.Succeeded {
		t.Fatalf("fresh original start CAS permitted duplicate mutation: %#v, %v", replay, err)
	}
	view, err = repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, committed)
	if err != nil {
		t.Fatal(err)
	}
	state, err = decode[storedPostgresRollback](
		postgresRollbackStateKind,
		store.at(stateKey, committed),
		stateKey,
		committed,
	)
	if err != nil {
		t.Fatal(err)
	}
	oldGrant := store.at(postgresRollbackFenceGrantKey(ref.WorkID), committed)
	_, fenced, _, err := openPostgresRollbackFenceState(ref, view, state, committed, oldGrant, fence, committed)
	if err != nil || fenced == nil {
		t.Fatalf("pending EnableOriginal lost the prior candidate fence: %v", err)
	}
	original, originalRev, err := openPostgresRollbackOriginal(
		ref,
		view,
		state,
		source,
		committed,
		fence,
		store.at(verifiedKey, committed),
		committed,
	)
	if err != nil || original == nil || originalRev != verifyRevision {
		t.Fatalf("replay lost immutable original verification at its first revision: %+v, %v", original, err)
	}
	enable, enableRev, err := openPostgresRollbackEnableOriginal(ref, view, state, original, originalRev, fence,
		store.at(enableKey, committed), committed, committed)
	if err != nil || enable == nil || enableRev != committed || view.Checkpoint.Record.Sequence != 4 {
		t.Fatalf("replay lost the exactly co-committed original start grant: %+v, %v", enable, err)
	}
	loaded.enable, loaded.enableRevision = enable, enableRev
	replay, err := preparePostgresRollbackEnableGrant(
		loaded,
		ref,
		request,
		at.Add(postgresRollbackPreflightAge),
		guards,
	)
	if err != nil || replay.ReplayRevision != committed || replay.Effect != prepared.Effect ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("duplicate grant did not return original inspection-only authority: %+v, %v", replay, err)
	}
	request.Observation.ObservedAt = at
	if _, err := preparePostgresRollbackEnableGrant(loaded, ref, request, at, guards); err == nil {
		t.Fatal("a new observation replayed a different grant")
	}
	verifyPostgresRollbackOriginalStarted(
		t,
		store,
		repository,
		ref,
		view,
		state,
		source,
		enable,
		enableRev,
		original,
		originalRev,
		fence,
	)
	view.Checkpoint.Record.Evidence = testInput("9")
	if _, _, err := openPostgresRollbackEnableOriginal(ref, view, state, original, originalRev, fence,
		store.at(enableKey, committed), committed, committed); err == nil {
		t.Fatal("original start replay accepted a replaced native checkpoint")
	}
}
