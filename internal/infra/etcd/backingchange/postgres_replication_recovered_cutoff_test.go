package backingchange

import (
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

func verifyRecoveredPostgresCutoff(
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
	actor := scope.Replacement
	observed := change.PostgresReplicationWriterFenceRecoveryObservation{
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
	}
	if scope.DrainGrant != nil {
		observed.DrainGrantRevision = scope.DrainGrant.Revision
	}
	proof, reference, err := change.CapturePostgresReplicationCutoff(scope.Plan, scope.Cutover, scope.Cutover.Plan.ID,
		scope.IsolationEvidence, change.PostgresReplicationSource{Runtime: scope.Intent.Effect.Target,
			Identity: observed.Source, ServerVersion: "16.13"})
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.ConfirmInterruptedPostgresReplicationCutoffDelivery(ctx, scope, nil); err == nil {
		t.Fatal("cutoff delivery opened before the replacement observation was committed")
	}
	prior, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx, ref, store.revision, actor, observed, at, resolve)
	if err != nil {
		t.Fatal(err)
	}
	priorRevision, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(ctx, prior, nil)
	if err != nil {
		t.Fatal(err)
	}
	observationKey := postgresReplicationWriterFenceRecoveryObservationKey(ref.WorkID, actor)
	markFixtureFirstVersion(store, observationKey)
	// A readiness update for the same actor can renew the executor revision
	// between the immutable writer observation and cutoff capture.
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	at = at.Add(time.Second)
	scope, err = repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, store.revision, actor, at, resolve)
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.ConfirmInterruptedPostgresReplicationCutoffDelivery(ctx, scope, nil); err != nil {
		t.Fatal(err)
	}
	request, report := recoverCutoffTestRequest(t, scope, change.PostgresReplicationWriterFenceRecoveryCutoff{
		Proof: proof, Reference: reference, PriorRevision: priorRevision, PriorEvidence: prior.Evidence, ObservedAt: at,
	})
	verifyRecoveredPostgresCutoffCommit(t, repository, store, ref, actor, request, report, at, resolve, false)
}

func recoverCutoffTestRequest(
	t *testing.T,
	scope InterruptedPostgresReplicationWriterFence,
	cutoff change.PostgresReplicationWriterFenceRecoveryCutoff,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, change.PostgresReplicationWriterFenceRecoveryCutoff) {
	t.Helper()
	wire := writerFenceTestWire(scope)
	observed, revision, proof := scope.DrainedWriterObservation()
	wire.WriterFenceRecovery.Cutoff = &executionplan.PostgresReplicationWriterFenceCutoffScope{
		Observation: observed, Revision: revision, Evidence: proof,
	}
	if scope.RecoveryDrainReceipt != nil {
		wire.WriterFenceRecovery.DrainRecovery = writerRecoveryDrainTestWire(scope)
		wire.WriterFenceRecovery.DrainRecovery.Receipt = scope.RecoveryDrainReceipt
	}
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatal(err)
	}
	request, err := executionplan.EncodePostgresReplicationWriterFenceCutoffRequest(delivery.GetScope(), cutoff)
	if err != nil {
		t.Fatal(err)
	}
	_, report, err := executionplan.DecodePostgresReplicationWriterFenceCutoffRequest(request, scope.Replacement)
	if err != nil {
		t.Fatal(err)
	}
	return request, report
}

func writerFenceTestWire(
	scope InterruptedPostgresReplicationWriterFence,
) executionplan.PostgresReplicationBridgeRetirementScope {
	return executionplan.PostgresReplicationBridgeRetirementScope{
		Forward: scope.Forward, Replacement: scope.Replacement, Plan: scope.Plan, Cutover: scope.Cutover,
		VerifyCandidateRevision: scope.Standby.Standby.VerifyCandidateRevision,
		Review: executionplan.PostgresRuntimeChangeReview{Source: scope.SlotReview.Source, Bridge: scope.BridgeReview,
			SeedTools: scope.SlotReview.SeedTools, SlotNonce: scope.SlotReview.AllocationNonce,
			MaximumRetainedWALBytes: scope.SlotReview.MaximumRetainedWALBytes},
		WriterFenceRecovery: &executionplan.PostgresReplicationWriterFenceRecovery{
			Verified:          scope.Standby.Standby,
			SlotReceipt:       scope.SlotReceipt,
			SlotRevision:      scope.SlotReceiptRevision,
			SlotEvidence:      scope.SlotReceiptEvidence,
			Seed:              scope.SeedReceipt,
			StandbyCreate:     scope.StandbyCreate,
			TLS:               scope.TLS,
			FenceEvidence:     scope.FenceEvidence,
			Grant:             scope.Grant,
			GrantEvidence:     scope.GrantEvidence,
			Isolation:         scope.Isolation,
			IsolationRevision: scope.IsolationRevision,
			IsolationEvidence: scope.IsolationEvidence,
			DrainGrant:        scope.DrainGrant,
			DrainEvidence:     scope.DrainGrantEvidence,
			Drain:             scope.Drain,
			DrainRevision:     scope.DrainRevision,
			DrainedEvidence:   scope.DrainEvidence,
		},
	}
}

func writerRecoveryDrainTestWire(
	scope InterruptedPostgresReplicationWriterFence,
) *executionplan.PostgresReplicationWriterRecoveryDrainScope {
	return &executionplan.PostgresReplicationWriterRecoveryDrainScope{
		Baseline: executionplan.PostgresReplicationWriterFenceCutoffScope{Observation: scope.RecoveryObservation,
			Revision: scope.RecoveryObservationRevision, Evidence: scope.RecoveryObservationEvidence},
		Grant: scope.RecoveryDrainGrant, GrantEvidence: scope.RecoveryDrainGrantEvidence,
	}
}

func verifyRecoveredPostgresCutoffCommit(
	t *testing.T,
	repository *Repository,
	store *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	report change.PostgresReplicationWriterFenceRecoveryCutoff,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
	continueRecovery bool,
) {
	t.Helper()
	ctx := t.Context()
	prepared, err := repository.PrepareInterruptedPostgresReplicationCutoff(
		ctx,
		ref,
		store.revision,
		actor,
		report,
		at,
		resolve,
	)
	if err != nil || len(prepared.Change.Mutations) != 4 || prepared.Evidence == report.Reference {
		t.Fatalf("recovered cutoff did not prepare four exact writes: %v", err)
	}
	stale := report
	stale.ObservedAt = stale.ObservedAt.Add(-time.Hour)
	if _, err := repository.PrepareInterruptedPostgresReplicationCutoff(
		ctx,
		ref,
		store.revision,
		actor,
		stale,
		at,
		resolve,
	); err == nil {
		t.Fatal("an old WAL observation acquired cutoff authority")
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	replacement := actor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, race, replacement)
	rival, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: race})
	if err != nil {
		t.Fatal(err)
	}
	competing := prepared
	competing.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := rival.CommitInterruptedPostgresReplicationCutoff(ctx, competing, nil); err == nil {
		t.Fatal("an old replacement actor committed after its executor changed")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationCutoff(ctx, prepared, nil)
	if err != nil {
		t.Fatal(err)
	}
	verifyRecoveredPostgresCutoffReadback(t, repository, store, ref, actor, request, prepared, revision, at, resolve,
		continueRecovery)
}

func verifyRecoveredPostgresCutoffReadback(t *testing.T, repository *Repository, store *mvccStore, ref AttemptRef,
	actor workexecution.Identity, request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	prepared PreparedInterruptedPostgresReplicationCutoff, revision int64, at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
	continueRecovery bool,
) {
	t.Helper()
	ctx := t.Context()
	markFixtureFirstVersion(store, postgresReplicationCutoffKey(ref.WorkID))
	markFixtureFirstVersion(store, ReceiptKey(ref.WorkID, 2))
	// Follow the full recovery journey from the fresh disconnect admission.
	// The other fence histories still prove that their exact cutoff opens final verification.
	if continueRecovery {
		t.Run("interrupted_verify_final_data_recovered_cutoff", func(t *testing.T) {
			verifyInterruptedPostgresReplay(t, store, ref, false, true)
		})
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.stateRevision != revision || loaded.view.Checkpoint.Record.Sequence != 4 ||
		loaded.state.Cutover.Pending != nil || len(loaded.state.Cutover.Receipts) != 2 ||
		loaded.state.Cutover.Receipts[1] != prepared.Receipt || loaded.view.Attempt.Attempt.FinishedAt != nil ||
		store.at(GrantKey(ref.WorkID, 3), store.revision) != nil ||
		store.at(postgresReplicationPrivatePromotionKey(ref.WorkID), store.revision) != nil {
		t.Fatal("recovered cutoff advanced further than the normal FenceOriginal receipt")
	}
	for _, claim := range loaded.view.Work.Item.Item.Claims {
		if store.at(workqueue.ClaimKey(claim), store.revision) == nil {
			t.Fatal("recovered cutoff prematurely released a claim")
		}
	}
	report := prepared.Report
	bad := report
	bad.ScopeSHA256 = strings.Repeat("a", 64)
	if _, err := repository.PrepareInterruptedPostgresReplicationCutoff(
		ctx,
		ref,
		store.revision,
		actor,
		bad,
		at,
		resolve,
	); err == nil {
		t.Fatal("different wire scope replayed accepted cutoff")
	}
	ack, err := repository.PrepareInterruptedPostgresReplicationCutoff(
		ctx,
		ref,
		store.revision,
		actor,
		report,
		at.Add(time.Hour),
		resolve,
	)
	if err != nil || ack.ReplayRevision != revision || ack.Evidence != prepared.Evidence ||
		len(ack.Change.Mutations) != 0 {
		t.Fatalf("recovered cutoff did not replay the exact durable proof: %v", err)
	}
	if current, err := repository.CommitInterruptedPostgresReplicationCutoff(ctx, ack, nil); err != nil ||
		current != revision {
		t.Fatalf("recovered cutoff replay failed its exact guards: %v", err)
	}
	opened, err := repository.PreparePostgresReplicationCutoff(ctx, ref, store.revision, report.PriorRevision, nil, at)
	if err == nil {
		t.Fatal("ordinary replay accepted the replacement observation as original FenceOriginal grant")
	}
	opened, err = repository.PreparePostgresReplicationCutoff(ctx, ref, store.revision,
		store.at(GrantKey(ref.WorkID, 2), store.revision).ModRevision, nil, at)
	if err != nil || opened.ReplayRevision != revision || opened.Report.Reference != report.Reference {
		t.Fatalf("ordinary cutoff lookup lost recovered FenceOriginal lineage: %v", err)
	}
	reply, err := executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
		executionplan.PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: ack.Evidence,
			WriterFenceRecoveryCutoff: &report})
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(reply, request, actor)
	if err != nil || accepted.Revision != revision || accepted.Evidence != ack.Evidence ||
		accepted.WriterFenceRecoveryCutoff == nil || !accepted.WriterFenceRecoveryCutoff.Equal(report) {
		t.Fatalf("wire reply did not preserve the recovered cutoff receipt: %v", err)
	}
	newActor := actor
	newActor.AgentID, newActor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, newActor)
	if _, err := repository.PrepareInterruptedPostgresReplicationCutoff(
		ctx,
		ref,
		store.revision,
		newActor,
		report,
		at,
		resolve,
	); err == nil {
		t.Fatal("a different replacement actor replayed the original authenticated cutoff request")
	}
	verifyRecoveredCutoffFinalDataAuthority(t, repository, store, ref, newActor, revision, prepared.Report.Reference,
		at.Add(time.Minute))
}

func verifyRecoveredCutoffFinalDataAuthority(t *testing.T, repository *Repository, store *mvccStore, ref AttemptRef,
	actor workexecution.Identity, revision int64, proof workexecution.Input, at time.Time,
) InterruptedPostgresReplicationReplay {
	t.Helper()
	scope, err := repository.ReadInterruptedPostgresReplicationReplay(t.Context(), ref, store.revision, actor, at)
	if err != nil || scope.CutoffRevision != revision || scope.CutoffEvidence != proof || scope.GrantRevision != 0 ||
		scope.Stage.Pending == nil || scope.Stage.Pending.Step != change.VerifyFinalData ||
		scope.WriterFence.Replacement != actor {
		t.Fatalf("recovered cutoff did not reopen exact final-data authority: %v", err)
	}
	return scope
}
