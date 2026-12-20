package backingchange

import (
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type recoveredWriterFenceTestStore struct {
	*protectedPostgresCleanupStore
	workID string
}

func (store *recoveredWriterFenceTestStore) Transact(ctx context.Context, guards []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	result, err := store.protectedPostgresCleanupStore.Transact(ctx, guards, mutations)
	if err == nil && result.Succeeded {
		for _, mutation := range mutations {
			if mutation.Key == postgresReplicationWriterFenceKey(store.workID) ||
				mutation.Key == postgresReplicationWriterFenceObservationKey(store.workID) ||
				strings.HasPrefix(
					mutation.Key,
					StateKey(store.workID)+"/postgres-replication-writer-fence-recovery-observation/",
				) {
				markFixtureFirstVersion(store.mvccStore, mutation.Key)
			}
		}
	}
	return result, err
}

func (store *recoveredWriterFenceTestStore) TransactDirectPostgresRestore(ctx context.Context,
	guards []keyvalue.Condition, mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	store.compares, store.writes = len(guards), len(mutations)
	return store.Transact(ctx, guards, mutations)
}

func verifyFreshRecoveredWriterFenceAdmission(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	scope InterruptedPostgresReplicationWriterFence,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) {
	t.Helper()
	store := &recoveredWriterFenceTestStore{protectedPostgresCleanupStore: &protectedPostgresCleanupStore{
		mvccStore: &mvccStore{records: maps.Clone(original.records), revision: original.revision},
	}, workID: ref.WorkID}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx, actor := t.Context(), scope.Replacement
	session := []keyvalue.Condition{{Key: workqueue.ExecutorKey(actor), ModRevision: scope.executorRevision}}
	attached := change.PostgresReplicationWriterFenceRecoveryObservation{FenceRevision: scope.FenceRevision,
		State: change.PostgresReplicationWriterAttached, Source: scope.Standby.Standby.SourceFloor, ObservedAt: at}
	prepared, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx, ref, store.revision, actor, attached, at, resolve)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		prepared,
		session,
	)
	if err != nil {
		t.Fatal(err)
	}
	at = at.Add(time.Minute)
	read, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.ConfirmInterruptedPostgresReplicationWriterFenceAttachedDelivery(ctx, read, session); err != nil {
		t.Fatal(err)
	}
	wire := writerFenceTestWire(read)
	wire.WriterFenceRecovery.Intent = read.Intent
	wire.WriterFenceRecovery.Attached = &executionplan.PostgresReplicationWriterFenceAttachedScope{
		Observation: attached, Revision: revision, Evidence: prepared.Evidence,
	}
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatal(err)
	}
	request, err := executionplan.EncodePostgresReplicationWriterFenceAttachedAdmissionRequest(delivery.GetScope())
	if err != nil {
		t.Fatal(err)
	}
	_, digest, err := executionplan.DecodePostgresReplicationWriterFenceAttachedAdmissionRequest(request, actor)
	if err != nil {
		t.Fatal(err)
	}
	admit := func(evidence workexecution.Input, author []keyvalue.Condition) (PreparedPostgresReplicationWriterFence, error) {
		return repository.AdmitInterruptedPostgresReplicationWriterFence(ctx, ref, store.revision, actor,
			revision, evidence, digest, at, resolve, author)
	}
	stale := []keyvalue.Condition{{Key: session[0].Key, ModRevision: session[0].ModRevision - 1}}
	if _, err := admit(prepared.Evidence, stale); err == nil {
		t.Fatal("stale session reserved a writer disconnect")
	}
	if _, err := admit(testInput("b"), session); err == nil {
		t.Fatal("foreign attachment evidence reserved a writer disconnect")
	}
	fresh, err := admit(prepared.Evidence, session)
	if err != nil || fresh.Grant.Replay || fresh.Grant.Recovery.ObservationRevision != revision ||
		fresh.Grant.Preflight.ObservedAt != attached.ObservedAt {
		t.Fatalf("same-process attached observation did not admit exactly one writer fence: %v", err)
	}
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: fresh.Grant.Revision, WriterFenceRecoveryAttachedGrant: &fresh.Grant,
	})
	before := store.revision
	replay, err := admit(prepared.Evidence, session)
	grant := fresh.Grant
	grant.Replay = true
	if err != nil || replay.Grant != grant || store.revision != before {
		t.Fatalf("replayed admission obtained another writer disconnect: %v", err)
	}
	verifyFreshRecoveredWriterFenceResult(
		t,
		repository,
		store.mvccStore,
		ref,
		scope,
		fresh.Grant,
		digest,
		session,
		resolve,
		delivery.GetScope(),
	)
}

func verifyFreshRecoveredWriterFenceResult(t *testing.T, repository *Repository, store *mvccStore, ref AttemptRef,
	scope InterruptedPostgresReplicationWriterFence, grant change.PostgresReplicationWriterFenceGrant, digest string,
	session []keyvalue.Condition, resolve PostgresReplicationWriterFenceRecoveryAuthority,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) {
	t.Helper()
	ctx, actor := t.Context(), scope.Replacement
	at := grant.AdmittedAt.Add(time.Second)
	isolated := change.PostgresReplicationWriterFenceRecoveryObservation{FenceRevision: scope.FenceRevision,
		GrantRevision: grant.Revision, State: change.PostgresReplicationWriterIsolated, Source: scope.Standby.Standby.SourceFloor,
		NoLocalWriters: true, NoPreparedTransactions: true, NoLogicalWriters: true, ObservedAt: at}
	if _, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx, ref, store.revision, actor, isolated, at, resolve); err == nil {
		t.Fatal("generic observation route accepted an unexpired disconnect")
	}
	commit := func(sha string, now time.Time) (PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation, int64, error) {
		return repository.CommitInterruptedPostgresReplicationWriterFenceResult(ctx, ref, store.revision, actor, grant,
			isolated, sha, now, resolve, session)
	}
	if _, _, err := commit(strings.Repeat("b", 64), at); err == nil {
		t.Fatal("different admission scope recorded a disconnect")
	}
	fresh, sealed, err := commit(digest, at)
	if err != nil || fresh.ReplayRevision <= grant.Revision || sealed <= fresh.ReplayRevision {
		t.Fatalf("same-actor fresh result failed to seal canonical isolation before expiry: %v", err)
	}
	request, err := executionplan.EncodePostgresReplicationWriterFenceAttachedResultRequest(wire, grant, isolated)
	if err != nil {
		t.Fatal(err)
	}
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: fresh.ReplayRevision, Evidence: fresh.Evidence, WriterFenceRecoveryObservation: &isolated,
	})
	if replay, originalSeal, err := commit(digest, grant.ExpiresAt.Add(time.Hour)); err != nil ||
		replay.ReplayRevision != fresh.ReplayRevision || originalSeal != sealed || store.revision != sealed {
		t.Fatalf("lost disconnect result ACK did not replay the exact durable evidence: %v", err)
	}
	current, err := repository.ReadInterruptedPostgresReplicationWriterFence(
		ctx,
		ref,
		store.revision,
		actor,
		at,
		resolve,
	)
	if err != nil || current.IsolationRevision != sealed || current.RecoveryObservationRevision != 0 ||
		current.Isolation.Recovery.ObservationRevision != fresh.ReplayRevision {
		t.Fatalf("fresh isolation reused a pre-grant or pre-isolation observation: %v", err)
	}
	later := actor
	later.AgentID, later.Generation = ids.New(ids.KindAgent), actor.Generation+1
	changed := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	installPostgresReplicationInterruptionReplacement(t, changed, later)
	next, err := NewRepository(changed)
	if err != nil {
		t.Fatal(err)
	}
	if old, err := next.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, changed.revision, later, grant.ExpiresAt, resolve); err != nil ||
		old.IsolationRevision != sealed ||
		old.Grant.Revision != grant.Revision ||
		!old.Grant.Replay {
		t.Fatalf("subsequent replacement lost exact isolation and read-only writer grant history: %v", err)
	}
	verifyRecoveredIsolationCutoff(
		t,
		repository,
		store,
		ref,
		current,
		isolated,
		grant.ExpiresAt.Add(time.Second),
		resolve,
		true,
	)
}
