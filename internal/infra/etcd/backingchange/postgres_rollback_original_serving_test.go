package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresRollbackOriginalServingCheckpoint(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	view workqueue.ResumeView,
	state storedPostgresRollback,
	source PostgresRollbackSource,
	started *storedPostgresRollbackOriginalStarted,
	startedRevision int64,
	grant *storedPostgresRollbackEnableOriginal,
	grantRevision int64,
) {
	t.Helper()
	ctx := t.Context()
	stateKey, startedKey := postgresRollbackStateKey(ref.WorkID), postgresRollbackOriginalStartedKey(ref.WorkID)
	endpointKey, servingKey := postgresRollbackOriginalEndpointKey(
		ref.WorkID,
	), postgresRollbackOriginalServingKey(
		ref.WorkID,
	)
	checked := started.Request.ObservedAt.Add(time.Millisecond)
	at := started.RecordedAt.Add(time.Second)
	request := PostgresRollbackOriginalServingRequest{
		StartedRevision: startedRevision,
		Original:        started.Request.Original,
		Candidate:       started.Request.Candidate,
		StableAlias:     backingendpoint.New(source.Forward.Service),
		NetworkName:     source.Serving.Candidate.Network,
		ServerVersion:   "16.13",
		Primary:         true,
		PostmasterStartedAt: started.Request.Original.StartedAt.Truncate(
			time.Microsecond,
		),
		CheckedAt:  checked,
		ObservedAt: at,
	}
	guards := []keyvalue.Condition{
		{Key: stateKey, ModRevision: startedRevision},
		{Key: startedKey, ModRevision: startedRevision},
		{Key: endpointKey},
		{Key: servingKey},
	}
	loaded := postgresRollbackSnapshot{
		view:            view,
		state:           state,
		source:          source,
		enabled:         started,
		enabledRevision: startedRevision,
	}
	for _, invalid := range []func(*PostgresRollbackOriginalServingRequest){
		func(r *PostgresRollbackOriginalServingRequest) { r.StartedRevision-- },
		func(r *PostgresRollbackOriginalServingRequest) { r.Original.Address = "172.20.1.8" },
		func(r *PostgresRollbackOriginalServingRequest) {
			r.Original.StartedAt = r.Original.StartedAt.Add(time.Second)
		},
		func(r *PostgresRollbackOriginalServingRequest) { r.Candidate.RestartDisabled = false },
		func(r *PostgresRollbackOriginalServingRequest) { r.StableAlias += "-foreign" },
		func(r *PostgresRollbackOriginalServingRequest) { r.NetworkName += "-foreign" },
		func(r *PostgresRollbackOriginalServingRequest) { r.ServerVersion = "17.1" },
		func(r *PostgresRollbackOriginalServingRequest) { r.Primary = false },
		func(r *PostgresRollbackOriginalServingRequest) {
			r.PostmasterStartedAt = r.PostmasterStartedAt.Add(-time.Millisecond)
		},
		func(r *PostgresRollbackOriginalServingRequest) {
			r.CheckedAt = started.Request.ObservedAt.Add(-time.Nanosecond)
		},
		func(r *PostgresRollbackOriginalServingRequest) { r.ObservedAt = r.CheckedAt.Add(-time.Nanosecond) },
	} {
		changed := request
		invalid(&changed)
		if _, err := preparePostgresRollbackOriginalServingReceipts(loaded, ref, changed, at, guards); err == nil {
			t.Fatalf("endpoint or serving readback accepted changed proof: %+v", changed)
		}
	}
	if _, err := preparePostgresRollbackOriginalServingReceipts(loaded, ref, request, at.Add(postgresRollbackPreflightAge), guards); err == nil {
		t.Fatal("expired rollback endpoint bracket was accepted")
	}
	prepared, err := preparePostgresRollbackOriginalServingReceipts(loaded, ref, request, at, guards)
	if err != nil || prepared.ReplayRevision != 0 || !prepared.RecordedAt.Equal(at) ||
		prepared.Endpoint.Effect.Sequence != 4 || prepared.Endpoint.Effect.Step != change.SwitchToOriginal ||
		prepared.Endpoint.Effect.After != state.Progress.Receipts[2].Proof || prepared.Serving.Effect.Sequence != 5 ||
		prepared.Serving.Effect.Step != change.VerifyOriginalServing || prepared.Serving.Effect.After != prepared.Endpoint.Proof ||
		prepared.Serving.Proof == prepared.Endpoint.Proof {
		t.Fatalf("valid readback did not bind separate canonical endpoint and serving receipts: %+v, %v", prepared, err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	race.records[startedKey] = slices.Clone(race.records[startedKey])
	race.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: startedKey, Value: race.at(startedKey, race.revision).Value,
	}}})
	denied, err := race.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations)
	if err != nil || denied.Succeeded || race.at(endpointKey, race.revision) != nil ||
		race.at(servingKey, race.revision) != nil ||
		race.at(workqueue.CheckpointKey(ref.AttemptID), race.revision).ModRevision != startedRevision {
		t.Fatalf("recreated start authority allowed partial endpoint or serving settlement: %#v, %v", denied, err)
	}
	committed := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, endpointKey)
	markFixtureFirstVersion(store, servingKey)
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
	reopened, historical, err := openPostgresRollbackOriginalStarted(ref, view, state, source, grant, grantRevision,
		store.at(startedKey, committed), committed, committed)
	if err != nil || reopened == nil || historical != startedRevision {
		t.Fatalf("serving state lost its previous original start revision: %+v, %v", reopened, err)
	}
	saved, savedRevision, err := openPostgresRollbackOriginalServing(ref, view, state, source, reopened, historical,
		store.at(endpointKey, committed), store.at(servingKey, committed), committed, committed)
	if err != nil || savedRevision != committed || saved.Request != request ||
		saved.EndpointProof != prepared.Endpoint.Proof ||
		view.Checkpoint.Record.Sequence != 6 ||
		view.Checkpoint.Record.Evidence != prepared.Serving.Proof {
		t.Fatalf("readback did not reopen exact linked receipt pair at single revision: %+v, %v", saved, err)
	}
	loaded.state, loaded.serving, loaded.servingRevision = state, saved, savedRevision
	replay, err := preparePostgresRollbackOriginalServingReceipts(loaded, ref, request, at.Add(time.Minute), guards)
	if err != nil || replay.ReplayRevision != committed || replay.Endpoint != prepared.Endpoint ||
		replay.Serving != prepared.Serving ||
		!replay.RecordedAt.Equal(at) ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("serving readback replay did not return the exact pair without writes: %+v, %v", replay, err)
	}
	request.ObservedAt = request.ObservedAt.Add(time.Nanosecond)
	if _, err := preparePostgresRollbackOriginalServingReceipts(loaded, ref, request, at, guards); err == nil {
		t.Fatal("changed observation reused settled endpoint authority")
	}
	loaded.view = view
	verifyPostgresRollbackRestartPublication(t, store, repository, loaded, ref, at)
}
