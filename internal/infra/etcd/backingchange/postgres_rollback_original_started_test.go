package backingchange

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresRollbackOriginalStarted(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	view workqueue.ResumeView,
	state storedPostgresRollback,
	source PostgresRollbackSource,
	grant *storedPostgresRollbackEnableOriginal,
	grantRevision int64,
	verified *storedPostgresRollbackOriginal,
	verifiedRevision int64,
	fence *keyvalue.KeyValue,
) {
	t.Helper()
	ctx := t.Context()
	stateKey, grantKey := postgresRollbackStateKey(ref.WorkID), postgresRollbackEnableOriginalKey(ref.WorkID)
	receiptKey := postgresRollbackOriginalStartedKey(ref.WorkID)
	loaded := postgresRollbackSnapshot{
		view:           view,
		state:          state,
		source:         source,
		enable:         grant,
		enableRevision: grantRevision,
	}
	at := grant.RecordedAt.Add(3 * time.Second)
	stopped := grant.Request.Observation
	request := PostgresRollbackOriginalStartedRequest{GrantRevision: grantRevision, Candidate: stopped.Candidate,
		ObservedAt: at.Add(
			-time.Second,
		), Original: PostgresRollbackStartedRuntime{ContainerID: stopped.Original.ContainerID,
			LocalImageID: stopped.OriginalImageID, ArtifactSHA256: stopped.OriginalArtifactSHA256, Storage: stopped.Original.Storage,
			StartedAt: grant.RecordedAt.Add(time.Second), NetworkID: source.Serving.Candidate.NetworkID,
			EndpointID: strings.Repeat("9", 64), Address: "172.20.1.7"}}
	guards := []keyvalue.Condition{
		{Key: stateKey, ModRevision: grantRevision},
		{Key: grantKey, ModRevision: grantRevision},
		{Key: fence.Key, ModRevision: fence.ModRevision},
		{Key: receiptKey},
	}
	for _, invalid := range []func(*PostgresRollbackOriginalStartedRequest){
		func(r *PostgresRollbackOriginalStartedRequest) { r.GrantRevision-- },
		func(r *PostgresRollbackOriginalStartedRequest) {
			r.Original.LocalImageID = "sha256:" + strings.Repeat("3", 64)
		},
		func(r *PostgresRollbackOriginalStartedRequest) { r.Original.ArtifactSHA256 = strings.Repeat("3", 64) },
		func(r *PostgresRollbackOriginalStartedRequest) { r.Original.Storage.Inode++ },
		func(r *PostgresRollbackOriginalStartedRequest) { r.Original.StartedAt = grant.RecordedAt },
		func(r *PostgresRollbackOriginalStartedRequest) { r.Original.NetworkID = strings.Repeat("7", 64) },
		func(r *PostgresRollbackOriginalStartedRequest) {
			r.Original.EndpointID = source.Serving.Candidate.EndpointID
		},
		func(r *PostgresRollbackOriginalStartedRequest) { r.Original.Address = "::ffff:172.20.1.7" },
		func(r *PostgresRollbackOriginalStartedRequest) { r.Candidate.FinishedAt = at },
		func(r *PostgresRollbackOriginalStartedRequest) { r.Candidate.RestartDisabled = false },
	} {
		changed := request
		invalid(&changed)
		if _, err := preparePostgresRollbackOriginalStartedReceipt(loaded, ref, changed, at, guards); err == nil {
			t.Fatalf("readback accepted a changed generation or fencing proof: %+v", changed)
		}
	}
	if _, err := preparePostgresRollbackOriginalStartedReceipt(loaded, ref, request, at.Add(postgresRollbackPreflightAge), guards); err == nil {
		t.Fatal("expired original start observation was accepted")
	}
	prepared, err := preparePostgresRollbackOriginalStartedReceipt(loaded, ref, request, at, guards)
	if err != nil || prepared.ReplayRevision != 0 || prepared.Receipt.Effect != grant.Effect ||
		!prepared.RecordedAt.Equal(at) {
		t.Fatalf("verified original start did not prepare a native receipt: %+v, %v", prepared, err)
	}
	replacement := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	replacement.records[grantKey] = slices.Clone(replacement.records[grantKey])
	replacement.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: grantKey, Value: replacement.at(grantKey, replacement.revision).Value,
	}}})
	denied, err := replacement.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations)
	if err != nil || denied.Succeeded || replacement.at(receiptKey, replacement.revision) != nil ||
		replacement.at(workqueue.CheckpointKey(ref.AttemptID), replacement.revision).ModRevision != grantRevision {
		t.Fatalf("recreated prior grant permitted partial receipt settlement: %#v, %v", denied, err)
	}
	committed := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, receiptKey)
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
	grant, reopenedRevision, err := openPostgresRollbackEnableOriginal(
		ref,
		view,
		state,
		verified,
		verifiedRevision,
		fence,
		store.at(grantKey, committed),
		committed,
		committed,
	)
	if err != nil || reopenedRevision != grantRevision {
		t.Fatalf("receipt did not preserve the EnableOriginal grant revision: %+v, %v", grant, err)
	}
	report, confirmed, err := openPostgresRollbackOriginalStarted(ref, view, state, source, grant, grantRevision,
		store.at(receiptKey, committed), committed, committed)
	if err != nil || confirmed != committed || report.Request != request || view.Checkpoint.Record.Sequence != 5 {
		t.Fatalf("could not reopen the co-committed original start readback: %+v, %v", report, err)
	}
	next, err := state.Progress.Begin(state.Plan)
	if err != nil || next.Pending.Step != change.SwitchToOriginal || next.Pending.After != prepared.Receipt.Proof {
		t.Fatalf("next rollback observation is not bound to exact started original: %+v, %v", next.Pending, err)
	}
	loaded.state, loaded.enabled, loaded.enabledRevision = state, report, confirmed
	again, err := preparePostgresRollbackOriginalStartedReceipt(loaded, ref, request, at.Add(time.Minute), guards)
	if err != nil || again.ReplayRevision != committed || again.Receipt != prepared.Receipt ||
		!again.RecordedAt.Equal(prepared.RecordedAt) || len(again.Change.Mutations) != 0 {
		t.Fatalf("receipt replay did not return the saved observation without new work: %+v, %v", again, err)
	}
	request.ObservedAt = request.ObservedAt.Add(time.Nanosecond)
	if _, err := preparePostgresRollbackOriginalStartedReceipt(loaded, ref, request, at, guards); err == nil {
		t.Fatal("changed readback replay replaced accepted runtime evidence")
	}
	verifyPostgresRollbackOriginalServingCheckpoint(
		t,
		store,
		repository,
		ref,
		view,
		state,
		source,
		report,
		confirmed,
		grant,
		grantRevision,
	)
}
