package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedPostgresReplicationProtectedSource(
	t *testing.T,
	store *mvccStore,
	ref AttemptRef,
	deadline time.Time,
	installRevision, receiptRevision int64,
	report change.PostgresReplicationProtectedSourceObservation,
) {
	t.Helper()
	ctx := t.Context()
	branch := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	replacement := ref.Executor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), replacement.Generation+1
	installPostgresReplicationInterruptionReplacement(t, branch, replacement)
	repository, err := NewRepository(branch)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.ReadInterruptedPostgresReplicationProtectedSource(
		ctx, ref, branch.revision, replacement, deadline.Add(-time.Second)); err == nil {
		t.Fatal("reopened protected source install before the original attempt expired")
	}
	at := deadline.Add(time.Second)
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSource(
		ctx,
		ref,
		branch.revision,
		replacement,
		at,
	)
	if err != nil || scope.Install.Revision != installRevision || scope.InstallEvidence.Validate() != nil ||
		scope.SourceReceiptRevision != receiptRevision || scope.SourceReceipt != report || !scope.Install.ExpiresAt.Before(at) ||
		scope.AttachedRevision >= scope.ReceiptRevision || scope.ReceiptRevision >= scope.SeedReceiptRevision ||
		scope.SeedReceiptRevision >= scope.MaterialRevision || scope.MaterialRevision >= installRevision {
		t.Fatalf("reopened wrong protected source authority at expiry: install %d, receipt %d, error %v",
			scope.Install.Revision, scope.SourceReceiptRevision, err)
	}
	storage := func(inode uint64) change.PostgresStorageIdentity {
		return change.PostgresStorageIdentity{Device: 1, Inode: inode}
	}
	observed := change.PostgresReplicationProtectedSourceRecoveryObservation{
		InstallRevision: installRevision, ObservedAt: at,
		Files: change.PostgresReplicationSourceFileCustody{State: change.PostgresReplicationSourceOriginal,
			HBA: change.PostgresReplicationSourceFilePair{
				Prior: storage(1),
			}, Auto: change.PostgresReplicationSourceFilePair{Prior: storage(2)}},
	}
	prepare := func() PreparedInterruptedPostgresReplicationProtectedSourceObservation {
		t.Helper()
		result, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceObservation(
			ctx, ref, branch.revision, replacement, observed, at)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	if receiptRevision > 0 {
		if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceObservation(
			ctx, ref, branch.revision, replacement, observed, at); err == nil {
			t.Fatal("accepted original files after forward receipt recorded them published")
		}
		observed.Files.State, observed.Files.Journal = change.PostgresReplicationSourcePublished, storage(3)
		observed.Files.HBA.Next, observed.Files.Auto.Next = storage(4), storage(5)
		observed.Files.TLSFiles = [3]change.PostgresStorageIdentity{storage(6), storage(7), storage(8)}
		observed.Files.StagedAt, observed.Files.InstalledAt = scope.Install.AdmittedAt, report.InstalledAt
	}
	prepared := prepare()
	for _, competing := range []string{
		postgresReplicationStandbyCreateKey(ref.WorkID),
		postgresReplicationSlotRetirementKey(ref.WorkID),
		postgresReplicationWALUndoKey(ref.WorkID),
	} {
		race := &mvccStore{records: maps.Clone(branch.records), revision: branch.revision}
		race.commit(
			t,
			workqueue.Change{
				Mutations: []keyvalue.Mutation{
					{Type: keyvalue.MutationPut, Key: competing, Value: []byte("competing effect")},
				},
			},
		)
		if result, err := race.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("competing effect escaped recovery guards for %s: %v", competing, err)
		}
		racedRepository, err := NewRepository(race)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := racedRepository.ReadInterruptedPostgresReplicationProtectedSource(ctx, ref, race.revision, replacement, at); err == nil {
			t.Fatalf("opened protected source history despite competing %s", competing)
		}
	}
	rev := branch.commit(t, prepared.Change)
	markFixtureFirstVersion(branch, postgresReplicationProtectedSourceRecoveryObservationKey(ref.WorkID, replacement))
	replay := prepare()
	if replay.ReplayRevision != rev || replay.Evidence != prepared.Evidence || len(replay.Change.Mutations) != 0 {
		t.Fatal("immutable protected source observation did not replay read-only")
	}
	verifyInterruptedPostgresReplicationProtectedSourceUndo(t, branch, ref, replacement, at, rev, observed)
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), replacement.Generation+1
	installPostgresReplicationInterruptionReplacement(t, branch, replacement)
	if err := repository.ConfirmGrantReplay(ctx, replay.Change.Conditions); err == nil {
		t.Fatal("stale protected source receipt guards survived Agent replacement")
	}
}
