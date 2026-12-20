package backingchange

import (
	"maps"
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

func verifyInterruptedWriterRecoveryDrain(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	scope InterruptedPostgresReplicationWriterFence,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repository, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	baseline := change.PostgresReplicationWriterFenceRecoveryObservation{
		FenceRevision:          scope.FenceRevision,
		GrantRevision:          scope.Grant.Revision,
		IsolationRevision:      scope.IsolationRevision,
		DrainRevision:          scope.DrainRevision,
		State:                  change.PostgresReplicationWriterIsolated,
		Source:                 scope.Standby.Standby.SourceFloor,
		NoLocalWriters:         true,
		NoPreparedTransactions: true,
		NoLogicalWriters:       true,
		ObservedAt:             at,
		Backends: make(
			[]change.PostgresReplicationWriterBackend,
			change.MaximumPostgresReplicationDrainBackends,
		),
	}
	for index := range baseline.Backends {
		baseline.Backends[index] = change.PostgresReplicationWriterBackend{
			PID: 2000000000 + int32(
				index,
			), StartedAt: at.Add(-time.Minute).Truncate(time.Second).Add(876543 * time.Microsecond),
		}
	}
	if scope.DrainGrant != nil {
		baseline.DrainGrantRevision = scope.DrainGrant.Revision
	}
	actor := scope.Replacement
	first := openTestWriterRecoveryDrain(t, store, repository, ref, actor, baseline, 0, resolve)
	early := first.Preflight
	early.ObservedAt = first.ExpiresAt.Add(-time.Millisecond)
	if _, err := repository.PrepareInterruptedPostgresReplicationWriterRecoveryDrain(
		ctx,
		ref,
		store.revision,
		actor,
		first.Revision,
		first.ObservationRevision,
		first.ObservationEvidence,
		early,
		early.ObservedAt,
		resolve,
	); err == nil {
		t.Fatal("a fresh census authorized a second dispatch before the first expired")
	}

	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	baseline.ObservedAt = first.ExpiresAt.Add(time.Second)
	second := openTestWriterRecoveryDrain(t, store, repository, ref, actor, baseline, first.Revision, resolve)
	nextAt := second.ExpiresAt.Add(time.Second)
	unsealed := baseline
	unsealed.ObservedAt = nextAt
	unsealed.Backends = nil
	if _, err := repository.PrepareInterruptedPostgresReplicationWriterRecoveryDrained(
		ctx,
		ref,
		store.revision,
		actor,
		change.PostgresReplicationWriterRecoveryDrainReceipt{
			Actor:         actor,
			GrantRevision: first.Revision,
			Observed:      unsealed,
		},
		nextAt,
		resolve,
	); err == nil {
		t.Fatal("an older round completed the current drain")
	}
	third := commitTestWriterRecoveryDrainRound(t, store, repository, ref, actor,
		second.Revision, second.ObservationRevision, second.ObservationEvidence, unsealed, resolve)
	if len(third.Preflight.Backends) != 0 {
		t.Fatal("a census-only round contained a writer dispatch")
	}
	verifyWriterRecoveryDrainedHandoff(t, store, repository, ref, actor, third, unsealed, resolve)
}

func openTestWriterRecoveryDrain(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	actor workexecution.Identity, baseline change.PostgresReplicationWriterFenceRecoveryObservation,
	predecessor int64, resolve PostgresReplicationWriterFenceRecoveryAuthority,
) change.PostgresReplicationWriterRecoveryDrainGrant {
	t.Helper()
	ctx, at := t.Context(), baseline.ObservedAt
	ready, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		ref,
		store.revision,
		actor,
		baseline,
		at,
		resolve,
	)
	if err != nil {
		t.Fatal(err)
	}
	baseRevision, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(ctx, ready, nil)
	if err != nil {
		t.Fatal(err)
	}
	markFixtureFirstVersion(store, ready.key)
	return commitTestWriterRecoveryDrainRound(
		t,
		store,
		repository,
		ref,
		actor,
		predecessor,
		baseRevision,
		ready.Evidence,
		baseline,
		resolve,
	)
}

func commitTestWriterRecoveryDrainRound(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	actor workexecution.Identity,
	predecessor, baseRevision int64,
	baseEvidence workexecution.Input,
	baseline change.PostgresReplicationWriterFenceRecoveryObservation,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) change.PostgresReplicationWriterRecoveryDrainGrant {
	t.Helper()
	ctx, at := t.Context(), baseline.ObservedAt
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, store.revision, actor, at, resolve)
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.ConfirmInterruptedPostgresReplicationWriterRecoveryDrainDelivery(ctx, scope, nil); err != nil {
		t.Fatal(err)
	}
	request := writerRecoveryDrainTestRequest(t, scope, &baseline, nil)
	claimed, observed, _, err := executionplan.DecodePostgresReplicationWriterRecoveryDrainRequest(request, actor)
	if err != nil || observed == nil || !observed.Equal(baseline) ||
		claimed.WriterFenceRecovery.DrainRecovery.Baseline.Revision != baseRevision ||
		claimed.WriterFenceRecovery.DrainRecovery.Baseline.Evidence != baseEvidence {
		t.Fatalf("wire request did not preserve the exact writer census: %v", err)
	}
	prepare := func() PreparedInterruptedPostgresReplicationWriterRecoveryDrain {
		t.Helper()
		result, err := repository.PrepareInterruptedPostgresReplicationWriterRecoveryDrain(
			ctx,
			ref,
			store.revision,
			actor,
			predecessor,
			baseRevision,
			baseEvidence,
			*observed,
			at,
			resolve,
		)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	prepared, competing := prepare(), prepare()
	if len(prepared.Change.Mutations) != 2 || prepared.Grant.Replay {
		t.Fatal("fresh drain round did not prepare one grant and the head")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationWriterRecoveryDrain(ctx, prepared, nil)
	if err != nil {
		t.Fatal(err)
	}
	prepared.Grant.Revision = revision
	verifyWriterRecoveryDrainReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		WriterRecoveryDrainGrant: &prepared.Grant, Revision: revision, Evidence: prepared.Evidence,
	})
	markFixtureFirstVersion(store, postgresReplicationWriterRecoveryDrainKey(ref.WorkID, predecessor))
	if _, err := repository.CommitInterruptedPostgresReplicationWriterRecoveryDrain(ctx, competing, nil); err == nil {
		t.Fatal("two transactions authorized the same writer census")
	}
	replay := prepare()
	if !replay.Grant.Replay || replay.ReplayRevision != revision || replay.Evidence != prepared.Evidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatal("recovering an admitted writer round enabled dispatch again")
	}
	if repeated, err := repository.CommitInterruptedPostgresReplicationWriterRecoveryDrain(
		ctx,
		replay,
		nil,
	); err != nil ||
		repeated != revision {
		t.Fatalf("replayed round did not retain its exact authority: %v", err)
	}
	verifyWriterRecoveryDrainReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		WriterRecoveryDrainGrant: &replay.Grant, Revision: revision, Evidence: replay.Evidence,
	})
	scope, err = repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, store.revision, actor, at, resolve)
	if err != nil || scope.RecoveryDrainGrant == nil || scope.RecoveryDrainGrant.Revision != revision ||
		(predecessor == 0) != (scope.RecoveryDrainPrior == nil) ||
		predecessor > 0 &&
			(scope.RecoveryDrainPrior.Revision != predecessor || scope.RecoveryDrainPriorEvidence.Validate() != nil) {
		t.Fatalf("read-only recovery lost the active grant or its immediate predecessor: %v", err)
	}
	if _, usable, _ := scope.DrainedWriterObservation(); usable != 0 {
		t.Fatal("an uncompleted recovery drain unlocked a cutoff")
	}
	return replay.Grant
}

func verifyWriterRecoveryDrainedHandoff(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	actor workexecution.Identity,
	grant change.PostgresReplicationWriterRecoveryDrainGrant,
	observed change.PostgresReplicationWriterFenceRecoveryObservation,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) {
	t.Helper()
	ctx := t.Context()
	at := grant.AdmittedAt.Add(time.Second)
	observed.ObservedAt = at
	receipt := change.PostgresReplicationWriterRecoveryDrainReceipt{
		Actor:         actor,
		GrantRevision: grant.Revision,
		Observed:      observed,
	}
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, store.revision, actor, at, resolve)
	if err != nil {
		t.Fatal(err)
	}
	request := writerRecoveryDrainTestRequest(t, scope, nil, &receipt)
	_, _, reported, err := executionplan.DecodePostgresReplicationWriterRecoveryDrainRequest(request, actor)
	if err != nil || reported == nil || !reported.Equal(receipt) {
		t.Fatalf("wire request did not retain the exact drained writer census: %v", err)
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationWriterRecoveryDrained(
		ctx,
		ref,
		store.revision,
		actor,
		*reported,
		at,
		resolve,
	)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := repository.CommitInterruptedPostgresReplicationWriterRecoveryDrain(ctx, prepared, nil)
	if err != nil {
		t.Fatal(err)
	}
	verifyWriterRecoveryDrainReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		WriterRecoveryDrained: prepared.Receipt, Revision: revision, Evidence: prepared.Evidence,
	})
	markFixtureFirstVersion(store, postgresReplicationWriterRecoveryDrainedKey(ref.WorkID))
	reopened, err := repository.PrepareInterruptedPostgresReplicationWriterRecoveryDrained(
		ctx,
		ref,
		store.revision,
		actor,
		receipt,
		at.Add(time.Hour),
		resolve,
	)
	if err != nil || reopened.ReplayRevision != revision || reopened.Evidence != prepared.Evidence ||
		len(reopened.Change.Mutations) != 0 {
		t.Fatalf("positive drained receipt did not replay immutably: %v", err)
	}
	scope, err = repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, store.revision, actor, at, resolve)
	if err != nil || scope.RecoveryObservation.Drained() || scope.RecoveryDrainReceipt == nil ||
		scope.RecoveryDrainReceiptRevision != revision {
		t.Fatalf("terminal drain mutated the original observation or failed to reopen: %v", err)
	}
	verifyWriterRecoveryDrainCutoff(t, store, repository, ref, actor, scope, resolve)
}

func verifyWriterRecoveryDrainCutoff(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	actor workexecution.Identity, scope InterruptedPostgresReplicationWriterFence,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) {
	t.Helper()
	ctx := t.Context()
	if err := repository.ConfirmInterruptedPostgresReplicationCutoffDelivery(ctx, scope, nil); err != nil {
		t.Fatal(err)
	}
	census, prior, evidence := scope.DrainedWriterObservation()
	if !census.Drained() || prior != scope.RecoveryDrainReceiptRevision ||
		evidence != scope.RecoveryDrainReceiptEvidence {
		t.Fatal("cutoff did not select the committed drain receipt")
	}
	raw, refEvidence, err := change.CapturePostgresReplicationCutoff(scope.Plan, scope.Cutover, scope.Cutover.Plan.ID,
		scope.IsolationEvidence, change.PostgresReplicationSource{Runtime: scope.Intent.Effect.Target,
			Identity: census.Source, ServerVersion: "16.13"})
	if err != nil {
		t.Fatal(err)
	}
	at := scope.RecoveryDrainGrant.ExpiresAt.Add(time.Second)
	request, report := recoverCutoffTestRequest(t, scope, change.PostgresReplicationWriterFenceRecoveryCutoff{
		Proof: raw, Reference: refEvidence, PriorRevision: prior, PriorEvidence: evidence, ObservedAt: at,
	})
	prepared, err := repository.PrepareInterruptedPostgresReplicationCutoff(
		ctx,
		ref,
		store.revision,
		actor,
		report,
		at,
		resolve,
	)
	if err != nil {
		t.Fatal(err)
	}
	cutoffRevision, err := repository.CommitInterruptedPostgresReplicationCutoff(ctx, prepared, nil)
	if err != nil {
		t.Fatal(err)
	}
	verifyWriterRecoveryDrainReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		WriterFenceRecoveryCutoff: &report, Revision: cutoffRevision, Evidence: prepared.Evidence,
	})
	markFixtureFirstVersion(store, postgresReplicationCutoffKey(ref.WorkID))
	markFixtureFirstVersion(store, ReceiptKey(ref.WorkID, 2))
	next := actor
	next.AgentID, next.Generation = ids.New(ids.KindAgent), actor.Generation+1
	branch := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	installPostgresReplicationInterruptionReplacement(t, branch, next)
	successor, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: branch})
	if err != nil {
		t.Fatal(err)
	}
	replay := verifyRecoveredCutoffFinalDataAuthority(t, successor, branch, ref, next, cutoffRevision,
		report.Reference, at.Add(time.Minute))
	if grant := replay.WriterFence.RecoveryDrainGrant; grant == nil || !grant.Replay ||
		grant.Revision != scope.RecoveryDrainGrant.Revision || grant.Actor.Generation >= next.Generation {
		t.Fatal("final readback did not inherit the exact committed drain grant")
	}
	reopened, err := repository.PreparePostgresReplicationCutoff(ctx, ref, store.revision, scope.FenceRevision, nil, at)
	if err != nil || reopened.Report.DrainRevision != prior || reopened.Report.DrainEvidence != evidence {
		t.Fatalf("ordinary cutoff lookup lost the committed drain lineage: %v", err)
	}
	noReceipt := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	noReceipt.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationDelete, Key: postgresReplicationWriterRecoveryDrainedKey(ref.WorkID),
	}}})
	other, err := NewRepository(noReceipt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.PreparePostgresReplicationCutoff(
		ctx,
		ref,
		noReceipt.revision,
		scope.FenceRevision,
		nil,
		at,
	); err == nil {
		t.Fatal("cutoff replay survived a missing immutable drain receipt")
	}
}

func writerRecoveryDrainTestRequest(
	t *testing.T,
	scope InterruptedPostgresReplicationWriterFence,
	preflight *change.PostgresReplicationWriterFenceRecoveryObservation,
	receipt *change.PostgresReplicationWriterRecoveryDrainReceipt,
) *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest {
	t.Helper()
	wire := writerFenceTestWire(scope)
	wire.WriterFenceRecovery.DrainRecovery = writerRecoveryDrainTestWire(scope)
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatal(err)
	}
	request, err := executionplan.EncodePostgresReplicationWriterRecoveryDrainRequest(
		delivery.GetScope(),
		preflight,
		receipt,
	)
	if err != nil {
		t.Fatal(err)
	}
	return request
}

func verifyWriterRecoveryDrainReply(
	t *testing.T,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
	expected executionplan.PostgresReplicationBridgeRetirementResult,
) {
	t.Helper()
	reply, err := executionplan.EncodePostgresReplicationBridgeRetirementReply(request, expected)
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(reply, request, actor)
	if err != nil || accepted.Revision != expected.Revision || accepted.Evidence != expected.Evidence ||
		expected.WriterRecoveryDrainGrant != nil && (accepted.WriterRecoveryDrainGrant == nil ||
			!sameWriterRecoveryDrainGrant(*accepted.WriterRecoveryDrainGrant, *expected.WriterRecoveryDrainGrant)) ||
		expected.WriterRecoveryDrained != nil && (accepted.WriterRecoveryDrained == nil ||
			!accepted.WriterRecoveryDrained.Equal(*expected.WriterRecoveryDrained)) ||
		expected.WriterFenceRecoveryCutoff != nil && (accepted.WriterFenceRecoveryCutoff == nil ||
			!accepted.WriterFenceRecoveryCutoff.Equal(*expected.WriterFenceRecoveryCutoff)) {
		t.Fatalf("wire reply did not preserve the exact writer recovery decision: %v", err)
	}
}
