package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresRollbackDeliveryReopensOnlyExactSameAttemptActions(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, at := nativeCutoverFixture(t)
	forward, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	source, progress := postgresRollbackFenceFixture(t, forward.state.Plan, at)
	loaded := postgresRollbackSnapshot{
		source: source,
		view:   forward.view,
		state:  storedPostgresRollback{Progress: progress},
	}
	initial, err := repository.readPostgresRollbackAssignmentStages(ctx, ref, loaded)
	if err != nil || initial != (PostgresRollbackAssignmentStages{}) {
		t.Fatalf("initial delivery returned unearned stage evidence: %+v, %v", initial, err)
	}

	loaded.state.Progress, err = progress.Begin(source.Plan)
	if err != nil {
		t.Fatal(err)
	}
	loaded.grantRevision = store.revision
	loaded.grant = &storedPostgresRollbackFenceGrant{Attempt: ref, Effect: *loaded.state.Progress.Pending,
		Preflight: PostgresRollbackPreflight{
			Original:   source.OriginalFence,
			Serving:    source.Serving.Candidate,
			ObservedAt: at.Add(time.Second),
		},
		RecordedAt: at.Add(2 * time.Second)}
	request := PostgresRollbackFenceActionRequest{
		GrantRevision: loaded.grantRevision,
		Action:        PostgresFenceDisableRestart,
		Candidate:     source.Serving.Candidate,
	}
	key := postgresRollbackFenceActionKey(ref.WorkID, request.Action)
	writeAction := func(owner AttemptRef) int64 {
		t.Helper()
		raw, err := encode(
			postgresRollbackFenceActionKind,
			storedPostgresRollbackFenceAction{Attempt: owner, Request: request},
		)
		if err != nil {
			t.Fatal(err)
		}
		revision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Key: key, Type: keyvalue.MutationPut, Value: raw,
		}}})
		markFixtureFirstVersion(store, key)
		loaded.view.Work.ReadRevision = revision
		return revision
	}
	actionRevision := writeAction(ref)
	replay, err := repository.readPostgresRollbackAssignmentStages(ctx, ref, loaded)
	if err != nil || replay.FenceGrantRevision != loaded.grantRevision || replay.Preflight == nil ||
		*replay.Preflight != loaded.grant.Preflight || replay.DisableRestartRevision != actionRevision || replay.ShutdownRevision != 0 ||
		replay.Fence != nil || store.revision != actionRevision {
		t.Fatalf("same-attempt delivery lost the durable restart-exclusion observation: %+v, %v", replay, err)
	}
	differentAttempt := ref
	differentAttempt.AttemptID = ids.New(ids.KindAttempt)
	writeAction(differentAttempt)
	if _, err := repository.readPostgresRollbackAssignmentStages(ctx, ref, loaded); err == nil {
		t.Fatal("delivery accepted another attempt's action")
	}
	loaded.grant = nil
	if _, err := repository.readPostgresRollbackAssignmentStages(ctx, ref, loaded); err == nil {
		t.Fatal("delivery accepted an action without its fence grant")
	}
}
