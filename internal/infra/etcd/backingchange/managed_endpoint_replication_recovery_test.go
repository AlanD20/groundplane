package backingchange

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestManagedReplicationEndpointRecoveryFencesSuccessiveAgents(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixtureWithPublication(t, configurePostgresReplicationSlotTestPlan(t))
	repository, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	managedReplicationEndpointActivationFixture(t, repository, store, ref, now)
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	activation := loaded.stateRevision
	pending, err := loaded.state.Cutover.Begin(loaded.state.Plan)
	if err != nil {
		t.Fatal(err)
	}
	first := ref.Executor
	first.AgentID, first.Generation = ids.New(ids.KindAgent), first.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, first)
	const sessionKey = "/test/managed-replication-endpoint-session"
	session := []keyvalue.Condition{
		{Key: sessionKey, ModRevision: putRollbackJoined(t, store, sessionKey, []byte("current"))},
	}
	scope := managedReplicationEndpointScope{loaded: loaded}
	scope.Effect, scope.dispatchAllowed = *pending.Pending, true
	scope.Endpoint.Activation = PreparedPostgresReplicationEnableCandidate{
		ReplayRevision:   activation,
		EnableRecordedAt: now,
	}
	scope.InterruptedManagedEndpointInspection = InterruptedManagedEndpointInspection{
		Forward: loaded.view.Attempt.Attempt, Plan: loaded.state.Plan, Cutover: pending, AuthorityInput: testInput("6"),
		Candidate: executionplan.StartedBackingPostgresCandidate{StartedAt: now, EndpointID: "candidate-endpoint"},
	}
	at := scope.Forward.Deadline.Add(time.Second)
	grant, err := repository.commitManagedReplicationEndpointGrant(ctx, ref, scope, session, at)
	if err != nil || grant <= activation {
		t.Fatalf("managed recovery did not reserve the exact normal Grant 5: %v", err)
	}
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 5))
	scope.GrantRevision = grant
	open := func(actor workexecution.Identity, at time.Time) {
		t.Helper()
		scope.loaded, err = repository.load(ctx, ref, store.revision)
		if err != nil {
			t.Fatal(err)
		}
		native, err := repository.readManagedReplicationEndpointNative(ctx, ref, store.revision, &scope, actor, at)
		if err != nil {
			t.Fatal(err)
		}
		scope.Conditions = append(scope.loaded.guards(ref), native...)
		scope.guards = scope.Conditions
	}
	open(first, at)
	dispatch, err := repository.commitManagedReplicationEndpointContinuation(ctx, ref, scope, first, session, at)
	if err != nil || dispatch <= grant {
		t.Fatalf("first recovery continuation did not co-commit lease and dispatch: %v", err)
	}
	markFixtureFirstVersion(store, managedEndpointDispatchKey(ref.WorkID))
	open(first, at)
	oldLease := scope.ActiveContinuation
	if oldLease.Revision != dispatch || scope.DispatchRevision != dispatch || !scope.AdmittedAt.Equal(at) ||
		repository.ConfirmInterruptedPostgresReplicationManagedEndpointDelivery(
			ctx, scope.InterruptedPostgresReplicationManagedEndpoint, first, session, at) != nil {
		t.Fatal("first lease did not reopen its exact dispatch under the same Agent")
	}
	second := first
	second.AgentID, second.Generation = ids.New(ids.KindAgent), first.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, second)
	justBefore := oldLease.ExpiresAt.Add(-time.Millisecond)
	open(second, justBefore)
	if _, err := repository.commitManagedReplicationEndpointContinuation(ctx, ref, scope, second, session, justBefore); err == nil {
		t.Fatal("another Agent obtained a continuation while the first lease was live")
	}
	if err := repository.ConfirmInterruptedPostgresReplicationManagedEndpointDelivery(
		ctx, scope.InterruptedPostgresReplicationManagedEndpoint, second, session, justBefore); err == nil {
		t.Fatal("second Agent obtained a copy of the first lease")
	}
	renewed, err := repository.commitManagedReplicationEndpointContinuation(
		ctx,
		ref,
		scope,
		second,
		session,
		oldLease.ExpiresAt,
	)
	if err != nil || renewed <= dispatch {
		t.Fatalf("expired continuation did not reopen for the replacement: %v", err)
	}
	if _, err := repository.commitManagedReplicationEndpointContinuation(ctx, ref, scope, second, session, oldLease.ExpiresAt); err == nil {
		t.Fatal("a stale snapshot renewed the same old continuation twice")
	}
	at = oldLease.ExpiresAt.Add(time.Second)
	open(second, at)
	verifyManagedReplicationEndpointRecoveryReceipt(
		t,
		repository,
		store,
		ref,
		scope,
		session,
		activation,
		dispatch,
		renewed,
		at,
	)
}

func verifyManagedReplicationEndpointRecoveryReceipt(
	t *testing.T,
	repository *Repository,
	store *mvccStore,
	ref AttemptRef,
	scope managedReplicationEndpointScope,
	session []keyvalue.Condition,
	activation, dispatch, continuation int64,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	report := change.ManagedEndpointSwitchReport{
		GrantRevision: scope.GrantRevision, DispatchRevision: dispatch, Authority: scope.AuthorityInput,
		Candidate: scope.Effect.Target, ObservedAt: at,
	}
	if !validManagedReplicationEndpointRecoveryReadback(report, scope.lease, at) ||
		scope.ActiveContinuation.Revision != continuation ||
		!scope.AdmittedAt.Before(scope.lease.IssuedAt) {
		t.Fatal("renewal lost the original dispatch or rejected exact route readback")
	}
	stale := report
	stale.ObservedAt = scope.lease.IssuedAt.Add(-time.Millisecond)
	if validManagedReplicationEndpointRecoveryReadback(stale, scope.lease, at) {
		t.Fatal("renewal accepted an observation predating its lease")
	}
	revision, receipt, err := repository.commitManagedReplicationEndpointReceipt(
		ctx,
		ref,
		scope,
		session,
		report,
		strings.Repeat("a", 64),
		at,
	)
	if err != nil || revision <= continuation || receipt.ObservedEndpointEpoch != scope.Effect.EndpointEpoch {
		t.Fatalf("exact managed endpoint witness did not commit: %v", err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	key := managedEndpointReceiptKey(ref.WorkID)
	saved, err := decode[storedManagedEndpointSwitch](
		managedEndpointReceiptKind,
		store.at(key, revision),
		key,
		revision,
	)
	if err != nil || saved.ReplicationRecovery == nil || saved.ReplicationRecovery.ActivationRevision != activation {
		t.Fatalf("receipt did not bind the activated boot: %v", err)
	}
	guard, err := repository.readManagedReplicationEndpointReceiptGuard(ctx, ref, revision, revision, loaded,
		scope.Candidate, receipt, saved, storedManagedEndpointDispatch{AdmittedAt: scope.AdmittedAt})
	if err != nil ||
		guard != (keyvalue.Condition{Key: managedReplicationEndpointContinuationKey(ref.WorkID), ModRevision: continuation}) ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running ||
		loaded.view.Checkpoint.Record.Sequence != 10 ||
		store.at(GrantKey(ref.WorkID, 6), revision) != nil {
		t.Fatalf("receipt failed to retain continuation or held Work: %v", err)
	}
}

func managedReplicationEndpointActivationFixture(
	t *testing.T,
	repository *Repository,
	store *mvccStore,
	ref AttemptRef,
	at time.Time,
) {
	t.Helper()
	for sequence := uint64(1); sequence <= 4; sequence++ {
		begin, err := repository.PrepareGrant(t.Context(), ref, store.revision, sequence, at)
		if err != nil {
			t.Fatal(err)
		}
		effect := begin.Effect
		grantKey := GrantKey(ref.WorkID, sequence)
		grantRevision := store.commit(t, begin.Change)
		markFixtureFirstVersion(store, grantKey)
		loaded, err := repository.load(t.Context(), ref, store.revision)
		if err != nil {
			t.Fatal(err)
		}
		receipt := change.Receipt{
			Effect:                effect,
			Observed:              effect.Target,
			Proof:                 testInput("b"),
			ObservedEndpointEpoch: effect.EndpointEpoch,
		}
		switch effect.Step {
		case change.VerifyCandidate:
			receipt.Observed.Runtime = testInput("c")
		case change.FenceOriginal:
			receipt.FinalCommit = testInput("d")
		case change.EnableCandidate:
			receipt.Observed.Runtime = testInput("7")
		}
		encoded, err := encode(
			receiptKind,
			storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: grantRevision}},
		)
		if err != nil {
			t.Fatal(err)
		}
		loaded.state.Cutover, err = loaded.state.Cutover.Acknowledge(loaded.state.Plan, receipt)
		if err != nil {
			t.Fatal(err)
		}
		receiptKey := ReceiptKey(ref.WorkID, sequence)
		finished, err := loaded.prepareTransition(effect, receiptKey, encoded, 2*sequence, at, loaded.guards(ref))
		if err != nil {
			t.Fatal(err)
		}
		store.commit(t, finished)
		markFixtureFirstVersion(store, receiptKey)
	}
}
