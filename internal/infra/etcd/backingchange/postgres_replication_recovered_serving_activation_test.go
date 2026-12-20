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
)

func verifyInterruptedActivationAfterForwardStarted(t *testing.T, original *mvccStore, ref AttemptRef,
	started executionplan.PostgresReplicationServingStarted, startedRevision int64, startedEvidence workexecution.Input,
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
	if loaded.state.Plan.Mode == change.Managed &&
		store.at(postgresReplicationRuntimeInputKey(ref.WorkID), store.revision) == nil {
		return // This synthetic precedent is exercised through the Create rejection.
	}
	actor := ref.Executor
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	scope, err := repository.ReadInterruptedPostgresReplicationServingStart(
		ctx, ref, store.revision, actor, loaded.view.Attempt.Attempt.Deadline.Add(time.Hour))
	if err != nil || scope.ObservationRevision != startedRevision || scope.observationRecovery != nil {
		t.Fatalf("ordinary Started record did not open a replacement verification: %v", err)
	}
	const key = "/test/forward-started-postgres-activation-session"
	verifyInterruptedServingActivation(t, store, ref, scope, started, startedRevision, startedEvidence,
		[]keyvalue.Condition{{Key: key, ModRevision: putRollbackJoined(t, store, key, []byte("current session"))}})
}

func verifyInterruptedServingActivation(t *testing.T, original *mvccStore, ref AttemptRef,
	scope InterruptedPostgresReplicationServingStart, started executionplan.PostgresReplicationServingStarted,
	startedRevision int64, startedEvidence workexecution.Input, session []keyvalue.Condition,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	measured := &protectedPostgresCleanupStore{mvccStore: store}
	repository, err := NewRepository(measured)
	if err != nil {
		t.Fatal(err)
	}
	actor := scope.Create.Storage.Shutdown.Promotion.WriterFence.Replacement
	at := scope.Grant.ExpiresAt.Add(time.Minute)
	deadline := scope.Create.Storage.Shutdown.Promotion.WriterFence.Forward.Deadline
	if !at.After(deadline) {
		at = deadline.Add(time.Second)
	}
	if !at.After(started.ObservedAt) {
		at = started.ObservedAt.Add(time.Second)
	}
	fresh := started
	fresh.ObservedAt, fresh.Identity.FlushLSN = at, "1/0"
	scope, err = repository.ReadInterruptedPostgresReplicationServingStart(ctx, ref, store.revision, actor, at)
	if err != nil {
		t.Fatal(err)
	}
	request, report := recoverServingStartTestRequest(t, scope, executionplan.PostgresReplicationInterruptedStartReport{
		Activate: true, Observation: &fresh})
	digest := report.ScopeSHA256
	if report.Observation == nil || *report.Observation != fresh {
		t.Fatal("wire activation request changed the physical readback")
	}
	commit := func(observed executionplan.PostgresReplicationServingStarted, guards []keyvalue.Condition,
		digest string, now time.Time,
	) (int64, change.Receipt, error) {
		return repository.CommitInterruptedPostgresReplicationServingActivation(ctx, ref, store.revision, actor, guards,
			startedRevision, startedEvidence, observed, digest, now)
	}
	for _, changed := range []func(*executionplan.PostgresReplicationServingStarted){
		func(report *executionplan.PostgresReplicationServingStarted) {
			report.StartedAt = report.StartedAt.Add(time.Millisecond)
		},
		func(report *executionplan.PostgresReplicationServingStarted) { report.Identity.Timeline++ },
		func(report *executionplan.PostgresReplicationServingStarted) { report.Identity.FlushLSN = "0/0" },
		func(report *executionplan.PostgresReplicationServingStarted) {
			report.EndpointID = strings.Repeat("9", 64)
		},
		func(report *executionplan.PostgresReplicationServingStarted) {
			report.ObservedAt = report.ObservedAt.Add(-time.Hour)
		},
	} {
		bad := fresh
		changed(&bad)
		if _, _, err := commit(bad, session, digest, at); err == nil {
			t.Fatal("foreign or stale running process advanced activation")
		}
	}
	stale := append([]keyvalue.Condition(nil), session...)
	stale[0].ModRevision--
	if _, _, err := commit(fresh, stale, digest, at); err == nil {
		t.Fatal("stale authenticated session advanced activation")
	}
	revision, receipt, err := commit(fresh, session, digest, at)
	if err != nil || revision <= startedRevision || receipt.Effect.Step != change.EnableCandidate ||
		receipt.Proof != startedEvidence {
		t.Fatalf("exact fresh serving readback did not activate candidate: %v", err)
	}
	verifyProtectedCleanupTransactionArms(t, measured)
	if measured.writes != 4 {
		t.Fatalf("serving activation issued %d native writes", measured.writes)
	}
	markFixtureFirstVersion(store, postgresReplicationEnableCandidateKey(ref.WorkID))
	markFixtureFirstVersion(store, ReceiptKey(ref.WorkID, 4))
	verifyInterruptedActivationState(t, repository, store, ref, revision, receipt, started, at)
	verifyRecoveredDirectEndpoint(t, store, ref, actor, session, revision, fresh, at)
	compacted := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	for key, versions := range compacted.records {
		compacted.records[key] = versions[len(versions)-1:]
	}
	reopened, err := NewRepository(compacted)
	if err != nil {
		t.Fatal(err)
	}
	delivery, err := reopened.ReadInterruptedPostgresReplicationDirectEndpoint(ctx, ref, compacted.revision, actor, at)
	if err != nil || delivery.Activation.ReplayRevision != revision || delivery.Activation.Receipt != receipt ||
		delivery.Activation.ActivationReadback != fresh || delivery.Start.Observation != started {
		t.Fatalf(
			"Direct endpoint recovery could not reopen exact activation and Start at the current revision: %v",
			err,
		)
	}
	if err := reopened.ConfirmInterruptedPostgresReplicationEndpointDelivery(ctx, delivery, session); err != nil {
		t.Fatalf("Direct endpoint recovery could not confirm the reopened scope: %v", err)
	}
	input, err := reopened.ReadInterruptedPostgresReplicationEndpointInput(ctx, ref, compacted.revision, delivery)
	if err != nil {
		t.Fatal(err)
	}
	defer input.Clear()
	if err := reopened.ConfirmInterruptedPostgresReplicationEndpointInput(ctx, input, session); err != nil {
		t.Fatalf("Direct endpoint recovery could not confirm its protected runtime: %v", err)
	}
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: revision, Evidence: receipt.Proof,
	})
	if _, _, err := commit(fresh, session, strings.Repeat("f", 64), at); err == nil {
		t.Fatal("a different authenticated delivery replayed activated state")
	}
	if reopened, observed, err := commit(fresh, session, digest, at.Add(time.Hour)); err != nil ||
		reopened != revision ||
		observed != receipt {
		t.Fatalf("lost activation acknowledgment did not replay the exact ordinary receipt: %v", err)
	}
	latest := actor
	latest.AgentID, latest.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, latest)
	if _, _, err := commit(fresh, session, digest, at); err == nil {
		t.Fatal("superseded Agent replayed activation")
	}
	verifyInterruptedActivationState(t, repository, store, ref, revision, receipt, started, at)
}

func verifyInterruptedActivationState(
	t *testing.T,
	repository *Repository,
	store *mvccStore,
	ref AttemptRef,
	revision int64,
	receipt change.Receipt,
	started executionplan.PostgresReplicationServingStarted,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.stateRevision != revision || loaded.view.Checkpoint.Record.Sequence != 8 ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running || loaded.view.Attempt.Attempt.FinishedAt != nil ||
		len(loaded.state.Cutover.Receipts) != 4 || loaded.state.Cutover.Receipts[3] != receipt ||
		loaded.state.Cutover.Pending != nil || store.at(GrantKey(ref.WorkID, 5), store.revision) != nil {
		t.Fatal("activation advanced a later effect or released the Work")
	}
	for _, claim := range loaded.view.Work.Item.Item.Claims {
		if store.at(workqueue.ClaimKey(claim), store.revision) == nil {
			t.Fatal("activation released a resource claim")
		}
	}
	opened, err := repository.readPostgresReplicationEnabledServing(ctx, ref, store.revision, loaded, at)
	if err != nil || opened.ReplayRevision != revision || opened.Receipt != receipt || opened.Started != started {
		t.Fatalf("endpoint history did not reopen recovered serving activation: %v", err)
	}
}
