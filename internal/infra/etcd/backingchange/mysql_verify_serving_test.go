package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
)

func TestMySQLVerifyServingReplaysOnlyTheExactCommittedSQLWitness(t *testing.T) {
	store, repository, ref, endpoint, prior, endpointRevision := mySQLDirectEndpointFixture(t)
	ctx, at := t.Context(), prior.ObservedAt.Add(time.Second)
	retained, err := repository.ReadMySQLDirectEndpoint(ctx, ref, store.revision)
	if err != nil || retained.Receipt != endpoint.Receipt || retained.Revision != endpointRevision ||
		retained.Request != prior {
		t.Fatalf("the exact committed endpoint did not reopen: %+v %v", retained, err)
	}
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 6, at)
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, grant.Change)
	retained, err = repository.ReadMySQLDirectEndpoint(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	state, err := repository.Read(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	request := MySQLVerifyServingRequest{Grant: grant.Effect, GrantRevision: revision, ObservedAt: at,
		ServerVersion: "8.4.4", ServerUUID: prior.Started.Started.Prepared.Storage.ServerUUID,
		Source: *state.Plan.RestoreArtifact, Consumers: state.Plan.Consumers}
	if got, err := repository.PrepareMySQLVerifyServing(ctx, ref, store.revision, request, at); err == nil ||
		len(got.Change.Mutations) != 0 {
		t.Fatal("serving report was accepted without the sealed input record")
	}
	record := storedMySQLVerifyServing{Attempt: environmentprojection.BackingMySQLRestoreAttempt(ref), Request: request}
	prepared, err := repository.prepareMySQLVerifyServingWitness(
		ctx,
		ref,
		store.revision,
		record,
		retained.Conditions,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	committed := store.commit(t, prepared.Change)
	retained, err = repository.ReadMySQLDirectEndpoint(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := repository.replayMySQLVerifyServing(
		ctx,
		ref,
		store.revision,
		record,
		prepared.Receipt,
		retained.Conditions,
		at,
	)
	if err != nil || replay.Receipt != prepared.Receipt || replay.ReplayRevision != committed ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("the exact serving witness did not replay read-only: %+v %v", replay, err)
	}
	for _, edit := range []func(*MySQLVerifyServingRequest){
		func(value *MySQLVerifyServingRequest) { value.Source = testInput("d") },
		func(value *MySQLVerifyServingRequest) { value.Consumers = testInput("e") },
		func(value *MySQLVerifyServingRequest) { value.ServerVersion = "8.4.5" },
		func(value *MySQLVerifyServingRequest) { value.ServerUUID = "e8c58501-4cd7-11ee-8179-00155d0e0025" },
	} {
		changed := record
		edit(&changed.Request)
		if got, err := repository.replayMySQLVerifyServing(ctx, ref, store.revision, changed, prepared.Receipt, retained.Conditions, at); err == nil ||
			len(got.Change.Mutations) != 0 {
			t.Fatal("changed SQL evidence replay was accepted")
		}
	}
}
