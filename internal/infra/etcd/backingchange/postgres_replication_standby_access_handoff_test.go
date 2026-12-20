package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresProtectedSourceAfterStandbyAccess(t *testing.T, repo *Repository, store *mvccStore, ref AttemptRef,
	actor workexecution.Identity, accessRetiredRevision int64, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	if _, err := repo.ReadInterruptedPostgresReplicationProtectedSource(ctx, ref, accessRetiredRevision-1, actor, at); err == nil {
		t.Fatal("protected source reopened before standby access retirement")
	}
	scope, err := repo.ReadInterruptedPostgresReplicationProtectedSource(ctx, ref, store.revision, actor, at)
	if err != nil || scope.StandbyAccessRetiredRevision != accessRetiredRevision ||
		scope.StandbyAccessRetiredEvidence.Validate() != nil {
		t.Fatalf("standby custody did not hand off the exact protected source: %v", err)
	}
	storage := func(inode uint64) change.PostgresStorageIdentity {
		return change.PostgresStorageIdentity{Device: 1, Inode: inode}
	}
	observed := change.PostgresReplicationProtectedSourceRecoveryObservation{
		InstallRevision: scope.Install.Revision,
		ObservedAt:      at,
		Files: change.PostgresReplicationSourceFileCustody{
			State:    change.PostgresReplicationSourcePublished,
			Journal:  storage(3),
			HBA:      change.PostgresReplicationSourceFilePair{Prior: storage(1), Next: storage(4)},
			Auto:     change.PostgresReplicationSourceFilePair{Prior: storage(2), Next: storage(5)},
			TLSFiles: [3]change.PostgresStorageIdentity{storage(6), storage(7), storage(8)},
			StagedAt: scope.Install.AdmittedAt, InstalledAt: scope.SourceReceipt.InstalledAt,
		},
	}
	stale := observed
	stale.ObservedAt = at.Add(-time.Millisecond)
	if _, err := repo.PrepareInterruptedPostgresReplicationProtectedSourceObservation(ctx, ref, store.revision, actor, stale, at); err == nil {
		t.Fatal("accepted protected source custody before retirement was observed")
	}
	prepare := func() PreparedInterruptedPostgresReplicationProtectedSourceObservation {
		t.Helper()
		result, err := repo.PrepareInterruptedPostgresReplicationProtectedSourceObservation(
			ctx,
			ref,
			store.revision,
			actor,
			observed,
			at,
		)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	receipt := prepare()
	unguarded := receipt.Change
	unguarded.Mutations = keyvalue.CloneMutations(receipt.Change.Mutations)
	unguarded.Mutations[0].Key = postgresReplicationPrivatePromotionKey(ref.WorkID)
	if _, handled, err := repo.CommitInterruptedPostgresReplicationAfterStandbyCheckpoint(
		ctx, ref, actor, unguarded, nil, scope.Install.Revision, 0,
	); !handled || err == nil {
		t.Fatal("larger checkpoint transaction accepted a promotion record")
	}
	branch := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	branch.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationStandbyAccessRetiredKey(ref.WorkID), Value: []byte("changed"),
	}}})
	rival, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: branch})
	if err != nil {
		t.Fatal(err)
	}
	previous := receipt.Change
	previous.Mutations = keyvalue.CloneMutations(receipt.Change.Mutations)
	if _, handled, err := rival.CommitInterruptedPostgresReplicationAfterStandbyCheckpoint(
		ctx, ref, actor, previous, nil, scope.Install.Revision, 0,
	); !handled || err == nil {
		t.Fatal("source checkpoint survived a changed standby receipt")
	}
	revision, handled, err := repo.CommitInterruptedPostgresReplicationAfterStandbyCheckpoint(
		ctx, ref, actor, receipt.Change, nil, scope.Install.Revision, 0,
	)
	if !handled || err != nil || revision <= accessRetiredRevision {
		t.Fatalf("source checkpoint failed after access retirement: %v", err)
	}
	key := postgresReplicationProtectedSourceRecoveryObservationKey(ref.WorkID, actor)
	markFixtureFirstVersion(store, key)
	replay := prepare()
	if replay.ReplayRevision != revision || replay.Evidence != receipt.Evidence {
		t.Fatal("source custody receipt did not replay immutably")
	}
	if reopened, handled, err := repo.CommitInterruptedPostgresReplicationAfterStandbyCheckpoint(
		ctx, ref, actor, replay.Change, nil, scope.Install.Revision, replay.ReplayRevision,
	); !handled || err != nil || reopened != revision {
		t.Fatalf("source receipt did not reopen under its original custody guards: %v", err)
	}
	verifyInterruptedPostgresReplicationProtectedSourceUndo(t, store, ref, actor, at, revision, observed)
}

func commitPostgresStandbyHandoffFixture(t *testing.T, store *mvccStore, ref AttemptRef,
	actor workexecution.Identity, prepared workqueue.Change, predecessorRevision int64,
) int64 {
	t.Helper()
	if store.at(postgresReplicationStandbyAccessRetiredKey(ref.WorkID), store.revision) == nil {
		return store.commit(t, prepared)
	}
	ledger, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	prepared.Mutations = keyvalue.CloneMutations(prepared.Mutations)
	revision, handled, err := ledger.CommitInterruptedPostgresReplicationAfterStandbyCheckpoint(
		t.Context(), ref, actor, prepared, nil, predecessorRevision, 0,
	)
	if !handled || err != nil {
		t.Fatalf("post-standby checkpoint rejected its prepared custody: %v", err)
	}
	return revision
}
