package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedPostgresReplicationWriterFence(t *testing.T, original *mvccStore, ref AttemptRef, fenceRevision,
	grantRevision, isolationRevision, drainGrantRevision, drainRevision int64, resolve PostgresReplicationWriterFenceRecoveryAuthority,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	deadline := loaded.view.Attempt.Attempt.Deadline
	replacement := ref.Executor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), replacement.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, replacement)
	if _, err := repository.ReadInterruptedPostgresReplicationWriterFence(
		ctx, ref, store.revision, replacement, deadline.Add(-time.Millisecond), resolve); err == nil {
		t.Fatal("writer fence readback opened before the original attempt expired")
	}
	at := deadline.Add(time.Second)
	if grantRevision == 0 {
		if _, err := repository.ReadInterruptedPostgresReplicationWriterFence(
			ctx,
			ref,
			store.revision,
			replacement,
			at,
			nil,
		); err == nil {
			t.Fatal("an absent disconnect grant could manufacture its own serving authority")
		}
	}
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(
		ctx,
		ref,
		store.revision,
		replacement,
		at,
		resolve,
	)
	if err != nil || scope.FenceRevision != fenceRevision || scope.FenceEvidence.Validate() != nil ||
		scope.Grant.Revision != grantRevision || scope.Intent.FenceRevision != fenceRevision ||
		(grantRevision > 0) != scope.Grant.Replay || (grantRevision > 0) != (scope.GrantEvidence.Validate() == nil) ||
		scope.IsolationRevision != isolationRevision || scope.DrainRevision != drainRevision {
		t.Fatalf("read-only fence recovery lost its exact original authority: %v", err)
	}
	if isolationRevision > 0 && (scope.IsolationEvidence.Validate() != nil || !scope.Isolation.RestartDisabled) {
		t.Fatal("historical isolation failed to preserve the immutable restart exclusion proof")
	}
	if drainRevision > 0 && (scope.DrainEvidence.Validate() != nil || scope.Drain.GrantRevision != drainGrantRevision) {
		t.Fatal("historical empty census lost its exact admission linkage")
	}
	if drainGrantRevision > 0 && (scope.DrainGrant == nil || scope.DrainGrant.Revision != drainGrantRevision ||
		!scope.DrainGrant.Replay || scope.DrainGrantEvidence.Validate() != nil) ||
		drainGrantRevision == 0 && scope.DrainGrant != nil {
		t.Fatal("historical drain failed to open the exact consumed grant and receipt")
	}
	if err := repository.ConfirmInterruptedPostgresReplicationWriterFenceRecoveryDelivery(ctx, scope, nil); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{postgresReplicationSlotReceiptKey(ref.WorkID), postgresReplicationStandbyCreateKey(ref.WorkID),
		postgresReplicationProtectedSetupReviewKey(ref.WorkID)} {
		changed := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		putRollbackJoined(t, changed, key, []byte("changed protected standby history"))
		reopened, err := NewRepository(changed)
		if err != nil {
			t.Fatal(err)
		}
		if err := reopened.ConfirmInterruptedPostgresReplicationWriterFenceRecoveryDelivery(
			ctx,
			scope,
			nil,
		); err == nil {
			t.Fatalf("probe delivery omitted its exact standby history guard for %s", key)
		}
	}
	verifyWriterFenceRecoveryObservationCommit(t, store, ref, scope, at, resolve)
	if scope.Grant.Revision == 0 {
		t.Run("replacement_admits_exact_attached_writer", func(t *testing.T) {
			verifyFreshRecoveredWriterFenceAdmission(t, store, ref, scope, at, resolve)
		})
	}
	if scope.Grant.Revision > 0 && scope.IsolationRevision == 0 {
		t.Run("seal_observed_isolation_and_continue", func(t *testing.T) {
			verifyRecoveredWriterIsolation(t, store, ref, scope, at, resolve)
		})
	}
	if scope.IsolationRevision > 0 {
		verifyRecoveredPostgresCutoff(t, store, ref, scope, at, resolve)
		if scope.DrainRevision == 0 {
			verifyInterruptedWriterRecoveryDrain(t, store, ref, scope, at, resolve)
		}
	}
	for _, key := range []string{
		ReceiptKey(ref.WorkID, 2), GrantKey(ref.WorkID, 3), postgresReplicationCutoffKey(ref.WorkID),
		postgresReplicationEnableCandidateKey(ref.WorkID), postgresReplicationStandbyRemovalKey(ref.WorkID),
	} {
		if !slices.Contains(scope.Conditions, keyvalue.Condition{Key: key}) {
			t.Fatalf("writer fence readback did not positively exclude %s", key)
		}
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: []byte("competing effect"),
		}}})
		racing, err := NewRepository(raced)
		if err != nil {
			t.Fatal(err)
		}
		if err := racing.ConfirmInterruptedPostgresReplicationWriterFenceRecoveryDelivery(ctx, scope, nil); err == nil {
			t.Fatalf("writer fence scope survived competing effect %s", key)
		}
		if _, err := racing.ReadInterruptedPostgresReplicationWriterFence(
			ctx,
			ref,
			raced.revision,
			replacement,
			at,
			resolve,
		); err == nil {
			t.Fatalf("writer fence recovery admitted concurrent effect %s", key)
		}
	}
	if grantRevision == 0 {
		for _, key := range []string{postgresReplicationWriterFenceKey(ref.WorkID), postgresReplicationWriterFenceObservationKey(ref.WorkID),
			postgresReplicationWriterDrainKey(ref.WorkID), postgresReplicationWriterDrainObservationKey(ref.WorkID)} {
			if !slices.Contains(scope.Conditions, keyvalue.Condition{Key: key}) {
				t.Fatalf("pre-disconnect observation failed to pin absence of %s", key)
			}
			changed := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
			putRollbackJoined(t, changed, key, []byte("competing writer authority"))
			reopened, err := NewRepository(changed)
			if err != nil {
				t.Fatal(err)
			}
			if err := reopened.ConfirmInterruptedPostgresReplicationWriterFenceRecoveryDelivery(
				ctx,
				scope,
				nil,
			); err == nil {
				t.Fatalf("new writer authority %s raced the attached readback", key)
			}
		}
	}
	installPostgresReplicationInterruptionReplacement(t, store, replacement)
	if err := repository.ConfirmInterruptedPostgresReplicationWriterFenceRecoveryDelivery(ctx, scope, nil); err == nil {
		t.Fatal("writer fence readback ignored replacement executor revision drift")
	}
}
