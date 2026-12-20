package backingchange

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestInterruptedPostgresReplicationWALObservation(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	first, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verify := store.commit(t, first.Change)
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 1))
	scope, err := repository.loadPostgresReplicationBridgeScope(ctx, ref, store.revision, verify, now)
	if err != nil {
		t.Fatal(err)
	}
	installed, wal, receipt, withoutReceipt := commitTestPostgresReplicationWAL(t, store, repository, ref, verify, now)
	walRevision, prior, next, at := installed.GrantRevision, installed.PriorFile, installed.ActiveFile, installed.ObservedAt
	receiptRevision := store.revision
	t.Run("accepted installation and retired bridge", func(t *testing.T) {
		ledger := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		verifyInterruptedWALAfterBridge(t, ledger, ref, verify, now)
	})
	for _, variant := range []struct {
		label           string
		ledger          *mvccStore
		receiptRevision int64
	}{
		{"no accepted installation receipt", withoutReceipt, 0},
		{"accepted installation receipt", store, receiptRevision},
	} {
		t.Run(variant.label, func(t *testing.T) {
			ledger := variant.ledger
			repository, err := NewRepository(ledger)
			if err != nil {
				t.Fatal(err)
			}
			replacement := ref.Executor
			replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), replacement.Generation+1
			after := scope.Forward.Deadline.Add(time.Second)
			if _, err := repository.ReadInterruptedPostgresReplicationWAL(ctx, ref, ledger.revision, replacement, after); err == nil {
				t.Fatal("an unregistered replacement reopened WAL authority")
			}
			executorRevision := installPostgresReplicationInterruptionReplacement(t, ledger, replacement)
			if _, err := repository.ReadInterruptedPostgresReplicationWAL(ctx, ref, ledger.revision, replacement, scope.Forward.Deadline.Add(-time.Nanosecond)); err == nil {
				t.Fatal("the replacement raced the original deadline")
			}
			recovery, err := repository.ReadInterruptedPostgresReplicationWAL(
				ctx,
				ref,
				ledger.revision,
				replacement,
				after,
			)
			if err != nil || !workexecution.SameAssignment(recovery.Forward, scope.Forward) ||
				recovery.Replacement != replacement ||
				recovery.VerifyCandidateRevision != verify ||
				recovery.Grant.Revision != walRevision ||
				recovery.GrantEvidence != wal.Evidence ||
				!recovery.Grant.Replay ||
				recovery.InstalledRevision != variant.receiptRevision ||
				!slices.Contains(
					recovery.Conditions,
					keyvalue.Condition{Key: workqueue.ExecutorKey(replacement), ModRevision: executorRevision},
				) {
				t.Fatalf("unexpected exact observation scope: %v", err)
			}
			if variant.receiptRevision != 0 &&
				(recovery.Installed != installed || recovery.InstalledEvidence != receipt.Evidence) {
				t.Fatal("recovery altered the original installation receipt")
			}
			observation := change.PostgresReplicationWALRecoveryObservation{InstallRevision: walRevision,
				Custody: change.PostgresReplicationWALFileCustody{
					State:     change.PostgresReplicationWALPublished,
					PriorFile: prior,
					NextFile:  next,
					StagedAt:  now,
				},
				Source: installed.Source, ActiveLimit: installed.WALKeepLimit, ConfigLoadedAt: at, ObservedAt: after,
			}
			verifyInterruptedWALObservation(t, ledger, repository, ref, recovery, observation, after)
		})
	}
}

func commitTestPostgresReplicationWAL(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	verify int64,
	now time.Time,
) (
	change.PostgresReplicationWALInstalled, PreparedPostgresReplicationWALPolicyInstall, PreparedPostgresReplicationWALPolicyInstalled, *mvccStore,
) {
	t.Helper()
	ctx := t.Context()
	scope, err := repository.loadPostgresReplicationBridgeScope(ctx, ref, store.revision, verify, now)
	if err != nil {
		t.Fatal(err)
	}
	proposal := change.PostgresReplicationWALPolicyPreflight{Intent: scope.SlotIntent,
		Source:       postgres16protocol.ReplicationIdentity{SystemID: "886621221", Timeline: 1, FlushLSN: "0/1234"},
		CurrentLimit: -1, ProposedLimit: scope.SlotIntent.MaximumRetainedWALBytes / (1 << 20) * (1 << 20),
		PriorAutoSHA256: strings.Repeat("a", 64), NextAutoSHA256: strings.Repeat("b", 64),
		ObservedAt: now, ConfigLoadedAt: now.Add(-time.Hour),
	}
	wal, err := repository.PreparePostgresReplicationWALPolicyInstall(ctx, ref, store.revision, verify, &proposal, now)
	if err != nil {
		t.Fatal(err)
	}
	keys := postgresReplicationWALPolicyKeys(ref.WorkID)
	walRevision := store.commit(t, wal.Change)
	markFixtureFirstVersion(store, keys[0])
	withoutReceipt := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	at := now.Add(time.Second)
	prior, next := change.PostgresStorageIdentity{
		Device: 1,
		Inode:  2,
	}, change.PostgresStorageIdentity{
		Device: 1,
		Inode:  3,
	}
	installed := change.PostgresReplicationWALInstalled{GrantRevision: walRevision, PriorFile: prior, ActiveFile: next,
		ActiveAutoSHA256: proposal.NextAutoSHA256, Source: proposal.Source, WALKeepLimit: proposal.ProposedLimit,
		ConfigLoadedAt: at, ObservedAt: at,
	}
	receipt, err := repository.PreparePostgresReplicationWALPolicyInstalled(
		ctx,
		ref,
		store.revision,
		verify,
		installed,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, keys[1])
	return installed, wal, receipt, withoutReceipt
}

func verifyInterruptedWALObservation(t *testing.T, store *mvccStore, repo *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationWAL, observed change.PostgresReplicationWALRecoveryObservation, now time.Time,
) {
	t.Helper()
	ctx, actor := t.Context(), scope.Replacement
	for _, breakObservation := range []func(*change.PostgresReplicationWALRecoveryObservation){
		func(bad *change.PostgresReplicationWALRecoveryObservation) { bad.InstallRevision-- },
		func(bad *change.PostgresReplicationWALRecoveryObservation) { bad.ObservedAt = now.Add(time.Second) },
		func(bad *change.PostgresReplicationWALRecoveryObservation) { bad.Source.Timeline++ },
	} {
		bad := observed
		breakObservation(&bad)
		if _, err := repo.PrepareInterruptedPostgresReplicationWALObservation(ctx, ref, store.revision, actor, bad, now); err == nil {
			t.Fatal("mismatched WAL observation was accepted")
		}
	}
	if scope.InstalledRevision > 0 {
		bad := observed
		bad.Custody.PriorFile.Inode += 2
		if _, err := repo.PrepareInterruptedPostgresReplicationWALObservation(ctx, ref, store.revision, actor, bad, now); err == nil {
			t.Fatal("valid but foreign file identity overrode the accepted install receipt")
		}
	} else {
		original := observed
		original.Custody = change.PostgresReplicationWALFileCustody{State: change.PostgresReplicationWALOriginal, PriorFile: observed.Custody.PriorFile}
		original.ActiveLimit = -1
		staged := observed
		staged.Custody.State, staged.ActiveLimit = change.PostgresReplicationWALStaged, -1
		for _, partial := range []change.PostgresReplicationWALRecoveryObservation{original, staged} {
			if candidate, err := repo.PrepareInterruptedPostgresReplicationWALObservation(ctx, ref, store.revision, actor, partial, now); err != nil ||
				candidate.Observation != partial || len(candidate.Change.Mutations) != 1 {
				t.Fatalf("exact partial custody %s could not be recorded: %v", partial.Custody.State, err)
			}
		}
	}
	for _, key := range []string{postgresReplicationBridgeKeys(ref.WorkID)[0], postgresReplicationSlotActionKey(ref.WorkID),
		postgresReplicationProtectedSourceInstallKey(ref.WorkID), postgresReplicationBridgeRetiredKey(ref.WorkID),
	} {
		branch := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		branch.commit(
			t,
			workqueue.Change{
				Mutations: []keyvalue.Mutation{
					{Type: keyvalue.MutationPut, Key: key, Value: []byte("competing effect")},
				},
			},
		)
		reader, err := NewRepository(branch)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reader.ReadInterruptedPostgresReplicationWAL(ctx, ref, branch.revision, actor, now); err == nil {
			t.Fatalf("recovery reopened with a later effect: %s", key)
		}
		if err := reader.ConfirmGrantReplay(ctx, scope.Conditions); err == nil {
			t.Fatalf("later effect raced the WAL observation: %s", key)
		}
	}
	prepared, err := repo.PrepareInterruptedPostgresReplicationWALObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		now,
	)
	key := postgresReplicationWALRecoveryObservationKey(ref.WorkID, actor)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Change.Mutations[0].Key != key {
		t.Fatalf("expected only the recovery observation mutation: %v", err)
	}
	revision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, key)
	if err := repo.ConfirmGrantReplay(ctx, prepared.Change.Conditions); err == nil {
		t.Fatal("another commit could overwrite the existing observation")
	}
	replay, err := repo.PrepareInterruptedPostgresReplicationWALObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		now.Add(time.Hour),
	)
	if err != nil || replay.Observation != observed || replay.Evidence != prepared.Evidence ||
		replay.RecordedAt != prepared.RecordedAt ||
		replay.ReplayRevision != revision ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("lost ACK did not replay the exact immutable observation: %v", err)
	}
	changed := observed
	changed.ObservedAt = now.Add(time.Second)
	if _, err := repo.PrepareInterruptedPostgresReplicationWALObservation(ctx, ref, store.revision, actor, changed, changed.ObservedAt); err == nil {
		t.Fatal("another observation replaced the persisted evidence")
	}
	newActor := actor
	newActor.AgentID, newActor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, newActor)
	if _, err := repo.ReadInterruptedPostgresReplicationWAL(ctx, ref, store.revision, actor, now); err == nil {
		t.Fatal("a superseded replacement reopened the recovery scope")
	}
	newScope, err := repo.ReadInterruptedPostgresReplicationWAL(ctx, ref, store.revision, newActor, now)
	if err != nil || newScope.ObservationRevision != 0 || store.records[key] == nil {
		t.Fatalf("new replacement did not retain the old immutable receipt independently: %v", err)
	}
	verifyInterruptedWALUndo(t, store, repo, ref, newActor, observed, now, nil)
}
