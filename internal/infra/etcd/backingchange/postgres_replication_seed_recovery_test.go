package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresReplicationInterruptedSeedPinsLaunchAndOptionalReceipt(t *testing.T) {
	t.Parallel()
	t.Run("already bounded WAL", func(t *testing.T) { testPostgresReplicationInterruptedSeed(t, false) })
	t.Run("WAL bounded by this operation", func(t *testing.T) { testPostgresReplicationInterruptedSeed(t, true) })
}

func testPostgresReplicationInterruptedSeed(t *testing.T, installBound bool) {
	t.Helper()
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	first, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verify := store.commit(t, first.Change)
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 1))
	bridgeAt := now
	walLimit := int64(256 * 1024 * 1024)
	if installBound {
		installed, _, _, _ := commitTestPostgresReplicationWAL(t, store, repository, ref, verify, now)
		bridgeAt = installed.ObservedAt.Add(time.Second)
		walLimit = installed.WALKeepLimit
	}
	commitStandbyTestBridge(t, store, repository, ref, verify, bridgeAt)
	at := bridgeAt.Add(time.Second)
	bridge, err := repository.loadPostgresReplicationBridgeProgress(ctx, ref, store.revision, verify, at)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	original := loaded.view.Attempt.Attempt
	intent, err := change.NewPostgresReplicationSlotIntent(
		original,
		first.Effect,
		bridge.Scope.Source,
		[16]byte{12},
		1024*1024*1024,
	)
	if err != nil {
		t.Fatal(err)
	}
	preflight := change.PostgresReplicationSlotPreflight{Intent: intent, SlotAbsent: true, ObservedAt: at,
		Source: postgres16protocol.ReplicationIdentity{
			SystemID: "886621221",
			Timeline: 1,
			FlushLSN: "0/1234",
		}, WALKeepLimit: walLimit}
	action, err := repository.PreparePostgresReplicationSlotAdmission(ctx, ref, store.revision, verify, &preflight, at)
	if err != nil {
		t.Fatal(err)
	}
	slotRevision := store.commit(t, action.Change)
	markFixtureFirstVersion(store, postgresReplicationSlotActionKey(ref.WorkID))
	binding := verifyPostgresReplicationSlotReceipt(t, store, repository, ref, verify, slotRevision, preflight, at)
	beforeLaunch := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	launch := verifyPostgresReplicationSeedLaunch(t, store, repository, ref, verify, binding, at.Add(3*time.Second))
	unreported := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	receipt := verifyPostgresReplicationSeedReceipt(t, store, repository, ref, verify, binding, launch)
	next := ref.Executor
	next.Generation++
	after := original.Deadline.Add(time.Second)
	early, err := NewRepository(beforeLaunch)
	if err != nil {
		t.Fatal(err)
	}
	installPostgresReplicationInterruptionReplacement(t, beforeLaunch, next)
	if _, err := early.ReadInterruptedPostgresReplicationSeed(ctx, ref, beforeLaunch.revision, next, after); err == nil {
		t.Fatal("original Slot receipt alone opened admitted Seed recovery")
	}
	for _, test := range []struct {
		name       string
		store      *mvccStore
		receiptRev int64
	}{
		{name: "lost Seed receipt", store: unreported},
		{name: "committed Seed receipt", store: store, receiptRev: receipt.ReplayRevision},
	} {
		t.Run(test.name, func(t *testing.T) {
			ledger, err := NewRepository(test.store)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ledger.ReadInterruptedPostgresReplicationSeed(ctx, ref, test.store.revision, next, after); err == nil {
				t.Fatal("unregistered replacement reopened Seed launch")
			}
			installPostgresReplicationInterruptionReplacement(t, test.store, next)
			if _, err := ledger.ReadInterruptedPostgresReplicationSeed(ctx, ref, test.store.revision, next, original.Deadline.Add(-time.Nanosecond)); err == nil {
				t.Fatal("closed Seed recovery opened before original execution expired")
			}
			scope, err := ledger.ReadInterruptedPostgresReplicationSeed(ctx, ref, test.store.revision, next, after)
			if err != nil || scope.Forward.ID != original.ID || scope.Replacement != next ||
				scope.VerifyCandidateRevision != verify ||
				scope.Binding.SlotReceipt != binding.SlotReceipt ||
				scope.Binding.SlotReceiptEvidence != binding.SlotReceiptEvidence ||
				scope.Launch != launch.Launch ||
				scope.LaunchRevision != launch.ReplayRevision ||
				!scope.LaunchRecordedAt.Equal(launch.RecordedAt) ||
				scope.LaunchEvidence.Validate() != nil ||
				scope.SeedReceiptRevision != test.receiptRev {
				t.Fatalf("Seed recovery lost immutable launch or Slot authority: %v", err)
			}
			if test.receiptRev == 0 && scope.SeedReceipt != (change.PostgresReplicationSeedReceipt{}) ||
				test.receiptRev > 0 &&
					(scope.SeedReceipt != receipt.Receipt || scope.SeedReceiptEvidence != receipt.Evidence) {
				t.Fatal("Seed recovery synthesized or changed the optional original receipt")
			}
			if err := ledger.ConfirmGrantReplay(ctx, scope.Conditions); err != nil {
				t.Fatalf("exact Seed guards did not hold: %v", err)
			}
			if _, err := ledger.ReadInterruptedPostgresReplicationSlot(ctx, ref, test.store.revision, next, after); err == nil {
				t.Fatal("pre-Seed cleanup accepted a consumed Seed launch")
			}
			for _, key := range []string{
				postgresReplicationProtectedMaterialsKey(ref.WorkID), postgresReplicationProtectedSourceInstallKey(ref.WorkID),
				postgresReplicationStandbyCreateKey(ref.WorkID), postgresReplicationSeedHelperRetiredKey(ref.WorkID),
				postgresReplicationSlotRecoveryObservationKey(ref.WorkID), postgresReplicationBridgeRetirementKey(ref.WorkID),
			} {
				raced := &mvccStore{records: maps.Clone(test.store.records), revision: test.store.revision}
				raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
					Type: keyvalue.MutationPut, Key: key, Value: []byte("later effect"),
				}}})
				racedLedger, err := NewRepository(raced)
				if err != nil {
					t.Fatal(err)
				}
				if err := racedLedger.ConfirmGrantReplay(ctx, scope.Conditions); err == nil {
					t.Fatalf("competing effect %s raced the delivered Seed scope", key)
				}
				if _, err := racedLedger.ReadInterruptedPostgresReplicationSeed(ctx, ref, raced.revision, next, after); err == nil {
					t.Fatalf("competing effect %s was allowed in admitted Seed recovery", key)
				}
			}
			if test.receiptRev == 0 {
				verifyInterruptedSeedStop(t, test.store, ref, scope, after)
			}
			verifyAdmittedSeedRemovalFromObservation(t, test.store, ref, scope, after)
			verifyInterruptedSeedObservationReceipt(t, test.store, ledger, ref, scope, after)
		})
	}
}

func verifyInterruptedSeedStop(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	seed InterruptedPostgresReplicationSeed,
	now time.Time,
) {
	t.Helper()
	ctx, actor := t.Context(), seed.Replacement
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repo, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ReadInterruptedPostgresReplicationSeedStop(ctx, ref, store.revision, actor, now); err == nil {
		t.Fatal("an admitted launch without a running observation opened Stop")
	}
	running := change.PostgresReplicationSeedObservation{
		LaunchRevision: seed.LaunchRevision,
		State:          change.PostgresReplicationSeedRunning,
		CreatedAt:      seed.Launch.ObservedAt,
		StartedAt:      seed.LaunchRecordedAt.Add(time.Millisecond),
		ObservedAt:     now,
	}
	observed, err := repo.PrepareInterruptedPostgresReplicationSeedObservation(
		ctx,
		ref,
		store.revision,
		actor,
		running,
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	obsRevision := store.commit(t, observed.Change)
	markFixtureFirstVersion(store, postgresReplicationSeedRecoveryObservationKey(ref.WorkID, actor))
	if _, err := repo.ReadInterruptedPostgresReplicationAdmittedSeedRemoval(ctx, ref, store.revision, actor, now); err == nil {
		t.Fatal("running helper custody bypassed Stop")
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationSeedStop(ctx, ref, store.revision, actor, obsRevision-1, now); err == nil {
		t.Fatal("another observation revision granted Stop")
	}
	admitted := now.Add(time.Hour)
	prepared, err := repo.PrepareInterruptedPostgresReplicationSeedStop(
		ctx,
		ref,
		store.revision,
		actor,
		obsRevision,
		admitted,
	)
	if err != nil || prepared.Grant.Replay || len(prepared.Change.Mutations) != 1 ||
		prepared.Change.Mutations[0].Key != postgresReplicationSeedStopKey(ref.WorkID) {
		t.Fatalf("expected bounded Stop grant for exact running helper: %v", err)
	}
	grantRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationSeedStopKey(ref.WorkID))
	if _, err := repo.ReadInterruptedPostgresReplicationAdmittedSeedRemoval(ctx, ref, store.revision, actor, admitted); err == nil {
		t.Fatal("an unconfirmed Stop authorized removal")
	}
	if err := repo.ConfirmGrantReplay(ctx, prepared.Change.Conditions); err == nil {
		t.Fatal("the grant allowed a second admission from the same precommit view")
	}
	replayed, err := repo.PrepareInterruptedPostgresReplicationSeedStop(
		ctx,
		ref,
		store.revision,
		actor,
		obsRevision,
		admitted,
	)
	if err != nil || !replayed.Grant.Replay || replayed.ReplayRevision != grantRevision ||
		replayed.GrantEvidence != prepared.GrantEvidence ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("expected Stop acknowledgement replay without dispatch rights: %v", err)
	}
	next := actor
	next.Generation++
	installPostgresReplicationInterruptionReplacement(t, store, next)
	if _, err := repo.ReadInterruptedPostgresReplicationSeedStop(ctx, ref, store.revision, next, admitted); err == nil {
		t.Fatal("a replacement opened readback before the old Stop window expired")
	}
	expired := replayed.Grant.ExpiresAt
	reopened, err := repo.PrepareInterruptedPostgresReplicationSeedStop(
		ctx,
		ref,
		store.revision,
		next,
		obsRevision,
		expired,
	)
	if err != nil || !reopened.Grant.Replay || reopened.Grant.Actor != actor || len(reopened.Change.Mutations) != 0 {
		t.Fatalf("replacement did not reopen exact prior Stop grant for readback only: %v", err)
	}
	exited := running
	code := 137
	exited.State, exited.ExitCode, exited.ObservedAt, exited.FinishedAt = change.PostgresReplicationSeedExited, &code, expired, expired
	stopped := change.PostgresReplicationSeedStopped{GrantRevision: grantRevision, Actor: next, Observation: exited}
	wrong := stopped
	wrong.Observation.StartedAt = wrong.Observation.StartedAt.Add(time.Millisecond)
	if _, err := repo.PrepareInterruptedPostgresReplicationSeedStopped(ctx, ref, store.revision, next, wrong, expired); err == nil {
		t.Fatal("another boot of the same helper was accepted as the stopped process")
	}
	receipt, err := repo.PrepareInterruptedPostgresReplicationSeedStopped(
		ctx,
		ref,
		store.revision,
		next,
		stopped,
		expired,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 ||
		receipt.Change.Mutations[0].Key != postgresReplicationSeedStoppedKey(ref.WorkID) {
		t.Fatalf("expected immutable exited readback of exact helper: %v", err)
	}
	stoppedRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationSeedStoppedKey(ref.WorkID))
	replay, err := repo.PrepareInterruptedPostgresReplicationSeedStopped(
		ctx,
		ref,
		store.revision,
		next,
		stopped,
		expired.Add(time.Hour),
	)
	if err != nil || replay.ReplayRevision != stoppedRevision || replay.Evidence != receipt.Evidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("expected exact stopped receipt replay: %v", err)
	}
	if _, err := repo.ReadInterruptedPostgresReplicationSlot(ctx, ref, store.revision, next, expired); err == nil {
		t.Fatal("a Stop receipt released the Slot while the helper remains present")
	}
	verifyAdmittedSeedRemoval(t, store, repo, ref, next, exited, stoppedRevision, expired)
}

func verifyInterruptedSeedObservationReceipt(t *testing.T, store *mvccStore, repo *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationSeed, now time.Time,
) {
	t.Helper()
	ctx, actor := t.Context(), scope.Replacement
	exitCode := 1
	observed := change.PostgresReplicationSeedObservation{
		LaunchRevision: scope.LaunchRevision,
		State:          change.PostgresReplicationSeedExited,
		CreatedAt:      scope.Launch.ObservedAt,
		StartedAt:      scope.LaunchRecordedAt.Add(time.Millisecond),
		FinishedAt:     now,
		ObservedAt:     now,
		ExitCode:       &exitCode,
	}
	if scope.SeedReceiptRevision != 0 {
		observed.StartedAt, observed.FinishedAt = scope.SeedReceipt.StartedAt, scope.SeedReceipt.ObservedAt
		if _, err := repo.PrepareInterruptedPostgresReplicationSeedObservation(ctx, ref, store.revision, actor, observed, now); err == nil {
			t.Fatal("an unsuccessful helper contradicted the saved successful Seed receipt")
		}
		exitCode = 0
	}
	prepared, err := repo.PrepareInterruptedPostgresReplicationSeedObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		now,
	)
	key := postgresReplicationSeedRecoveryObservationKey(ref.WorkID, actor)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Change.Mutations[0].Key != key {
		t.Fatalf("expected observation-only receipt: %v", err)
	}
	revision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, key)
	if err := repo.ConfirmGrantReplay(ctx, scope.Conditions); err == nil {
		t.Fatal("a second observation raced the committed receipt")
	}
	late := now.Add(time.Hour)
	replay, err := repo.PrepareInterruptedPostgresReplicationSeedObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		late,
	)
	if err != nil || replay.ReplayRevision != revision || replay.Evidence != prepared.Evidence ||
		len(replay.Change.Mutations) != 0 || !replay.Observation.Equal(observed) {
		t.Fatalf("exact lost ACK replay failed: %v", err)
	}
	observed.ObservedAt = observed.ObservedAt.Add(time.Millisecond)
	if _, err := repo.PrepareInterruptedPostgresReplicationSeedObservation(ctx, ref, store.revision, actor, observed, late); err == nil {
		t.Fatal("a conflicting observation replaced the immutable receipt")
	}
	actor.Generation++
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	next, err := repo.ReadInterruptedPostgresReplicationSeed(ctx, ref, store.revision, actor, late)
	if err != nil || next.ObservationRevision != 0 || next.LaunchRevision != scope.LaunchRevision ||
		store.records[key] == nil {
		t.Fatalf("new replacement did not retain the old receipt and get independent observation scope: %v", err)
	}
}
