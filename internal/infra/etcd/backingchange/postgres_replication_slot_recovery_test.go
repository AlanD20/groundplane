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

func TestPostgresReplicationInterruptedSlotPinsActionAndOptionalReceipt(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	first, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verify := store.commit(t, first.Change)
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 1))
	commitStandbyTestBridge(t, store, repository, ref, verify, now)
	at := now.Add(time.Second)
	bridge, err := repository.loadPostgresReplicationBridgeProgress(ctx, ref, store.revision, verify, at)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	attempt := loaded.view.Attempt.Attempt
	intent, err := change.NewPostgresReplicationSlotIntent(
		attempt,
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
		}, WALKeepLimit: 256 * 1024 * 1024}
	action, err := repository.PreparePostgresReplicationSlotAdmission(ctx, ref, store.revision, verify, &preflight, at)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, action.Change)
	markFixtureFirstVersion(store, postgresReplicationSlotActionKey(ref.WorkID))
	report := change.PostgresReplicationSlotReceipt{Intent: intent, GrantRevision: grantRevision,
		Source: preflight.Source, WALKeepLimit: preflight.WALKeepLimit, Inactive: true, RestartLSN: "0/1230",
		WALStatus: "reserved", SafeWALBytes: 32 * 1024 * 1024, ObservedAt: at.Add(time.Second)}
	receipt, err := repository.PreparePostgresReplicationSlotReceipt(
		ctx,
		ref,
		store.revision,
		verify,
		&report,
		report.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	unreported := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	receiptRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationSlotReceiptKey(ref.WorkID))
	replacement := ref.Executor
	replacement.Generation++
	for _, test := range []struct {
		name       string
		store      *mvccStore
		receiptRev int64
	}{
		{name: "lost Slot report", store: unreported},
		{name: "committed Slot report", store: store, receiptRev: receiptRevision},
	} {
		t.Run(test.name, func(t *testing.T) {
			ledger, err := NewRepository(test.store)
			if err != nil {
				t.Fatal(err)
			}
			after := attempt.Deadline.Add(time.Second)
			if _, err := ledger.ReadInterruptedPostgresReplicationSlot(ctx, ref, test.store.revision, replacement, after); err == nil {
				t.Fatal("an unregistered replacement reopened Slot recovery")
			}
			installPostgresReplicationInterruptionReplacement(t, test.store, replacement)
			if _, err := ledger.ReadInterruptedPostgresReplicationSlot(ctx, ref, test.store.revision, replacement,
				attempt.Deadline.Add(-time.Nanosecond)); err == nil {
				t.Fatal("original Slot dispatch was still permitted")
			}
			scope, err := ledger.ReadInterruptedPostgresReplicationSlot(
				ctx,
				ref,
				test.store.revision,
				replacement,
				after,
			)
			if err != nil || scope.Forward.ID != attempt.ID || scope.VerifyCandidateRevision != verify ||
				scope.Replacement != replacement ||
				scope.Attach != bridge.Attach ||
				scope.Attached != bridge.Attached ||
				scope.AttachedRevision != bridge.AttachedRevision ||
				scope.AttachedEvidence != bridge.AttachedEvidence ||
				!scope.Grant.Replay ||
				scope.Grant.Revision != grantRevision ||
				scope.Grant.Preflight != preflight ||
				scope.GrantEvidence.Validate() != nil ||
				scope.ReceiptRevision != test.receiptRev {
				t.Fatalf("Slot recovery lost its exact source, grant, or attachment: %+v %v", scope, err)
			}
			if test.receiptRev == 0 && scope.Receipt != (change.PostgresReplicationSlotReceipt{}) ||
				test.receiptRev != 0 && (scope.Receipt != report || scope.ReceiptEvidence != receipt.Evidence) {
				t.Fatal("Slot recovery substituted or synthesized receipt")
			}
			if err := ledger.ConfirmGrantReplay(ctx, scope.Conditions); err != nil {
				t.Fatalf("exact Slot comparisons did not hold: %v", err)
			}
			observed := change.PostgresReplicationSlotRecoveryObservation{Intent: intent, GrantRevision: grantRevision,
				ReceiptRevision: test.receiptRev, Source: preflight.Source, ObservedAt: after, Absent: test.receiptRev == 0}
			if test.receiptRev != 0 {
				observed.Inactive, observed.WALStatus = true, "lost"
				if _, err := ledger.PrepareInterruptedPostgresReplicationSlotObservation(ctx, ref, test.store.revision, replacement, observed, after); err == nil {
					t.Fatal("committed Slot receipt opened recovery without helper absence")
				}
				verifyInterruptedPostgresReplicationSeedHelperRetirement(t, test.store, ref, replacement, scope, after)
				helperGrant := commitTestPostgresSeedHelperRetirementGrant(
					t,
					test.store,
					ledger,
					ref,
					replacement,
					change.PostgresReplicationSeedHelperPreflight{
						SlotReceiptRevision: test.receiptRev,
						ObservedAt:          after,
					},
					after,
				)
				report := change.PostgresReplicationSeedHelperRetired{
					GrantRevision: helperGrant,
					Actor:         replacement,
					ObservedAt:    after,
				}
				helper, err := ledger.PrepareInterruptedPostgresReplicationSeedHelperRetired(
					ctx,
					ref,
					test.store.revision,
					replacement,
					test.receiptRev,
					helperGrant,
					&report,
					after,
				)
				if err != nil || len(helper.Change.Mutations) != 1 {
					t.Fatalf("zero-effect helper absence could not prepare a receipt: %+v %v", helper, err)
				}
				helperRevision := test.store.commit(t, helper.Change)
				markFixtureFirstVersion(test.store, postgresReplicationSeedHelperRetiredKey(ref.WorkID))
				scope, err = ledger.ReadInterruptedPostgresReplicationSlot(
					ctx,
					ref,
					test.store.revision,
					replacement,
					after,
				)
				if err != nil || scope.SeedHelperGrantRevision != helperGrant ||
					scope.SeedHelperRetiredRevision != helperRevision ||
					scope.SeedHelperRetiredEvidence != helper.Evidence {
					t.Fatalf("Slot recovery lost its helper absence: %+v %v", scope, err)
				}
			}
			for _, edit := range []func(*change.PostgresReplicationSlotRecoveryObservation){
				func(bad *change.PostgresReplicationSlotRecoveryObservation) { bad.GrantRevision++ },
				func(bad *change.PostgresReplicationSlotRecoveryObservation) { bad.ReceiptRevision++ },
				func(bad *change.PostgresReplicationSlotRecoveryObservation) { bad.Source.Timeline++ },
				func(bad *change.PostgresReplicationSlotRecoveryObservation) {
					bad.ObservedAt = attempt.Deadline.Add(-time.Nanosecond)
				},
				func(bad *change.PostgresReplicationSlotRecoveryObservation) { bad.Absent, bad.Inactive = false, false },
			} {
				bad := observed
				edit(&bad)
				if _, err := ledger.PrepareInterruptedPostgresReplicationSlotObservation(ctx, ref, test.store.revision, replacement, bad, after); err == nil {
					t.Fatal("foreign, stale or unsafe Slot observation was accepted")
				}
			}
			prepared, err := ledger.PrepareInterruptedPostgresReplicationSlotObservation(
				ctx,
				ref,
				test.store.revision,
				replacement,
				observed,
				after,
			)
			if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Evidence.Validate() != nil {
				t.Fatalf("exact Slot observation was not prepared: %+v %v", prepared, err)
			}
			defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
			for _, key := range []string{
				postgresReplicationSeedLaunchKey(ref.WorkID),
				postgresReplicationProtectedSourceInstallKey(ref.WorkID),
				postgresReplicationBridgeAttachObservationKey(ref.WorkID),
				postgresReplicationBridgeDetachKey(ref.WorkID),
				postgresReplicationBridgeRetirementKey(ref.WorkID),
			} {
				raced := &mvccStore{records: maps.Clone(test.store.records), revision: test.store.revision}
				raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
					Type: keyvalue.MutationPut, Key: key, Value: []byte("competing effect"),
				}}})
				racedLedger, err := NewRepository(raced)
				if err != nil {
					t.Fatal(err)
				}
				if err := racedLedger.ConfirmGrantReplay(ctx, scope.Conditions); err == nil {
					t.Fatalf("Slot read scope bypassed racing effect %s", key)
				}
				if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
					result.Succeeded {
					t.Fatalf("competing effect %s raced Slot observation: %+v %v", key, result, err)
				}
				if _, err := racedLedger.ReadInterruptedPostgresReplicationSlot(ctx, ref, raced.revision, replacement, after); err == nil {
					t.Fatalf("Slot read scope opened after competing effect %s", key)
				}
			}
			observationRevision := test.store.commit(t, prepared.Change)
			markFixtureFirstVersion(test.store, postgresReplicationSlotRecoveryObservationKey(ref.WorkID))
			if result, err := test.store.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
				result.Succeeded {
				t.Fatalf("concurrent Slot observation overwrote immutable evidence: %+v %v", result, err)
			}
			newer := replacement
			newer.Generation++
			installPostgresReplicationInterruptionReplacement(t, test.store, newer)
			later := after.Add(time.Hour)
			committed, err := ledger.ReadInterruptedPostgresReplicationSlot(ctx, ref, test.store.revision, newer, later)
			if err != nil || committed.ObservationRevision != observationRevision ||
				committed.Observation != observed ||
				committed.ObservationEvidence != prepared.Evidence {
				t.Fatalf("next replacement did not read exact Slot observation: %+v %v", committed, err)
			}
			verifyInterruptedPostgresReplicationSlotRetirement(t, test.store, ref, newer, committed, later)
			replay, err := ledger.PrepareInterruptedPostgresReplicationSlotObservation(
				ctx,
				ref,
				test.store.revision,
				newer,
				observed,
				later,
			)
			if err != nil || replay.ReplayRevision != observationRevision || replay.Evidence != prepared.Evidence ||
				len(replay.Change.Mutations) != 0 {
				t.Fatalf("Slot observation was not reopened read-only after expiry: %+v %v", replay, err)
			}
			observed.ObservedAt = later
			if _, err := ledger.PrepareInterruptedPostgresReplicationSlotObservation(ctx, ref, test.store.revision, newer, observed, later); err == nil {
				t.Fatal("replacement observation rewrote the original accepted facts")
			}
		})
	}
}
