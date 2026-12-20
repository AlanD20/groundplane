package backingchange

import (
	"context"
	"maps"
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresReplicationWriterFence(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	fenceRevision int64,
	at time.Time,
	standby PostgresReplicationVerifiedStandbyEvidence,
) {
	t.Helper()
	ctx := t.Context()
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	authorityKey := "/test/retained-postgres-serving-authority"
	deletionKey := "/test/retained-postgres-serving-deletion"
	authorityRevision := putRollbackJoined(t, store, authorityKey, []byte("trusted retained serving binding"))
	binding := change.PostgresReplicationWriterFenceBinding{Mode: loaded.state.Plan.Mode, Authority: testInput("8"),
		Serving: change.PostgresReplicationEndpoint{
			Network:    ids.New(ids.KindNetwork),
			NetworkID:  strings.Repeat("8", 64),
			EndpointID: strings.Repeat("9", 64),
			Address:    netip.MustParseAddr("10.77.25.2"),
		}}
	if loaded.state.Plan.Mode == change.Direct {
		binding.Serving.Network = postgresReplicationDirectEndpointTestNetwork(loaded.state.Plan)
	}
	authority := PostgresReplicationWriterFenceAuthority{Binding: binding,
		Conditions: []keyvalue.Condition{{Key: authorityKey, ModRevision: authorityRevision}, {Key: deletionKey}}}
	intent, err := change.NewPostgresReplicationWriterFenceIntent(
		*loaded.state.Cutover.Pending,
		fenceRevision,
		standby.Standby,
		standby.Revision,
		binding,
	)
	if err != nil {
		t.Fatal(err)
	}
	preflight := change.PostgresReplicationWriterFencePreflight{
		Intent:                   intent,
		ExactlyReviewedEndpoints: true,
		ObservedAt:               at,
	}
	if _, err := repository.PreparePostgresReplicationWriterFence(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		nil,
		&preflight,
		at,
	); err == nil {
		t.Fatal("an Agent's preflight manufactured trusted serving authority")
	}
	if _, err := repository.PreparePostgresReplicationWriterFence(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		&authority,
		nil,
		at,
	); err == nil {
		t.Fatal("lookup manufactured a new disconnect")
	}
	for _, mutate := range []func(*change.PostgresReplicationWriterFencePreflight){
		func(value *change.PostgresReplicationWriterFencePreflight) {
			value.Intent.Binding.Serving.EndpointID = strings.Repeat("a", 64)
		},
		func(value *change.PostgresReplicationWriterFencePreflight) {
			value.Intent.Private = value.Intent.Binding.Serving
		},
		func(value *change.PostgresReplicationWriterFencePreflight) {
			value.Intent.Original.Target.ContainerID = strings.Repeat("b", 64)
		},
		func(value *change.PostgresReplicationWriterFencePreflight) {
			value.Intent.Standby.Runtime = value.Intent.Effect.Target.Runtime
		},
		func(value *change.PostgresReplicationWriterFencePreflight) { value.ExactlyReviewedEndpoints = false },
		func(value *change.PostgresReplicationWriterFencePreflight) { value.ObservedAt = at.Add(-time.Hour) },
	} {
		altered := preflight
		mutate(&altered)
		if _, err := repository.PreparePostgresReplicationWriterFence(
			ctx,
			ref,
			store.revision,
			fenceRevision,
			&authority,
			&altered,
			at,
		); err == nil {
			t.Fatal("foreign or stale preflight obtained disconnect authority")
		}
	}
	prepare := func() PreparedPostgresReplicationWriterFence {
		t.Helper()
		prepared, err := repository.PreparePostgresReplicationWriterFence(
			ctx,
			ref,
			store.revision,
			fenceRevision,
			&authority,
			&preflight,
			at,
		)
		if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant.Replay || prepared.Grant.Revision != 0 ||
			prepared.Grant.Preflight != preflight || !prepared.Grant.ExpiresAt.Equal(at.Add(change.PostgresReplicationWriterFenceWindow)) {
			t.Fatalf("the exact fence did not prepare one bounded disconnect: %v", err)
		}
		return prepared
	}
	t.Run("interrupted_writer_fence_before_disconnect", func(t *testing.T) {
		resolve := func(_ context.Context, view workqueue.ResumeView, verified change.PostgresReplicationVerifiedStandby) (*PostgresReplicationWriterFenceAuthority, error) {
			if !view.ActiveAttempt || view.CurrentExecutor || verified != standby.Standby ||
				view.Work.ReadRevision <= authorityRevision {
				t.Fatal("resolver did not receive the exact historical Work and standby")
			}
			return &authority, nil
		}
		verifyInterruptedPostgresReplicationWriterFence(t, store, ref, fenceRevision, 0, 0, 0, 0, resolve)
	})
	first, competing := prepare(), prepare()
	for _, key := range []string{authorityKey, deletionKey} {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		putRollbackJoined(t, raced, key, []byte("changed serving authority"))
		if result, err := raced.Transact(ctx, first.Change.Conditions, first.Change.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("serving attachment drift raced writer-fence admission: %+v %v", result, err)
		}
	}
	committed := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationWriterFenceKey(ref.WorkID))
	t.Run("interrupted_writer_fence_pending", func(t *testing.T) {
		verifyInterruptedPostgresReplicationWriterFence(t, store, ref, fenceRevision, committed, 0, 0, 0, nil)
	})
	if result, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("two requests obtained authority to disconnect the same endpoint: %+v %v", result, err)
	}
	replayed, err := repository.PreparePostgresReplicationWriterFence(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		nil,
		nil,
		first.Grant.ExpiresAt.Add(time.Second),
	)
	if err != nil || len(replayed.Change.Mutations) != 0 || !replayed.Grant.Replay ||
		replayed.Grant.Revision != committed ||
		replayed.Grant.Preflight != preflight ||
		!replayed.Grant.ExpiresAt.Equal(first.Grant.ExpiresAt) {
		t.Fatalf("exact retained admission could not reopen read-only: %v", err)
	}
	observation := change.PostgresReplicationWriterFenceObservation{Intent: intent, GrantRevision: committed,
		ServingAbsent: true, PrivateOnly: true, RestartDisabled: true, ObservedAt: first.Grant.ExpiresAt}
	if proof, err := observation.Reference(); err != nil || proof.ID != intent.Effect.Plan.ID {
		t.Fatalf("exact network isolation evidence did not encode: %v", err)
	}
	bad := observation
	bad.PrivateOnly = false
	if _, err := bad.Reference(); err == nil {
		t.Fatal("observation without continued private replication attachment encoded")
	}
	if _, err := repository.ReadPostgresReplicationWriterFenceObservation(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		observation.ObservedAt,
	); err == nil {
		t.Fatal("unused physical readback was inferred from the disconnect admission")
	}
	if _, err := repository.PreparePostgresReplicationWriterFenceObservation(
		ctx, ref, store.revision, fenceRevision, &observation, observation.ObservedAt,
	); err == nil {
		t.Fatal("ordinary disconnect lacked its committed restart exclusion")
	}
	verifyPostgresReplicationWriterRestartExclusion(t, store, ref, replayed.Grant)
	for _, mutate := range []func(*change.PostgresReplicationWriterFenceObservation){
		func(value *change.PostgresReplicationWriterFenceObservation) { value.PrivateOnly = false },
		func(value *change.PostgresReplicationWriterFenceObservation) { value.ServingAbsent = false },
		func(value *change.PostgresReplicationWriterFenceObservation) { value.RestartDisabled = false },
		func(value *change.PostgresReplicationWriterFenceObservation) { value.GrantRevision-- },
		func(value *change.PostgresReplicationWriterFenceObservation) {
			value.ObservedAt = first.Grant.AdmittedAt.Add(-time.Millisecond)
		},
	} {
		altered := observation
		mutate(&altered)
		if _, err := repository.PreparePostgresReplicationWriterFenceObservation(
			ctx,
			ref,
			store.revision,
			fenceRevision,
			&altered,
			observation.ObservedAt,
		); err == nil {
			t.Fatal("unproved physical isolation settled the consumed grant")
		}
	}
	readback, err := repository.PreparePostgresReplicationWriterFenceObservation(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		&observation,
		observation.ObservedAt,
	)
	if err != nil || len(readback.Change.Mutations) != 1 || readback.Evidence.Validate() != nil {
		t.Fatalf("exact physical observation did not prepare a sidecar: %v", err)
	}
	observedRevision := store.commit(t, readback.Change)
	markFixtureFirstVersion(store, postgresReplicationWriterFenceObservationKey(ref.WorkID))
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != fenceRevision || loaded.state.Cutover.Pending == nil ||
		loaded.state.Cutover.Pending.Step != change.FenceOriginal || len(loaded.state.Cutover.Receipts) != 1 {
		t.Fatalf("physical observation advanced native FenceOriginal without WAL cutoff: %v", err)
	}
	replayedObservation, err := repository.ReadPostgresReplicationWriterFenceObservation(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		observation.ObservedAt,
	)
	if err != nil || len(replayedObservation.Change.Mutations) != 0 ||
		replayedObservation.ReplayRevision != observedRevision ||
		replayedObservation.Evidence != readback.Evidence ||
		replayedObservation.Observation != observation {
		t.Fatalf("pending cutoff failed to reopen its exact physical observation: %v", err)
	}
	raw, finalCommit, err := change.CapturePostgresReplicationCutoff(
		loaded.state.Plan,
		loaded.state.Cutover,
		intent.Effect.Plan.ID,
		readback.Evidence,
		change.PostgresReplicationSource{
			Runtime:       intent.Effect.Target,
			Identity:      standby.Standby.SourceFloor,
			ServerVersion: "16.13",
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(raw)
	report := Report{
		GrantRevision: fenceRevision,
		Receipt: change.Receipt{Effect: intent.Effect, Proof: readback.Evidence,
			Observed: intent.Effect.Target, FinalCommit: finalCommit},
	}
	cutoffAt := observation.ObservedAt.Add(time.Second)
	if _, err := repository.PrepareReceipt(ctx, ref, store.revision, report, cutoffAt); err == nil {
		t.Fatal("generic runtime change path accepted unsupported cutoff")
	}
	typed := PostgresReplicationCutoffReport{DrainRevision: observedRevision, DrainEvidence: readback.Evidence,
		Reference: finalCommit, Cutoff: raw, ObservedAt: cutoffAt}
	if _, err := repository.PreparePostgresReplicationCutoff(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		&typed,
		cutoffAt,
	); err == nil {
		t.Fatal("typed cutoff accepted network isolation alone without an empty writer census")
	}
	drain := verifyPostgresReplicationWriterDrain(t, store, repository, ref, fenceRevision, replayedObservation)
	t.Run("interrupted_writer_fence_drain_receipt", func(t *testing.T) {
		verifyInterruptedPostgresReplicationWriterFence(t, store, ref, fenceRevision, committed, observedRevision,
			drain.Observation.GrantRevision, drain.ReplayRevision, nil)
	})
	cutoffAt = drain.RecordedAt.Add(time.Second)
	typed.DrainRevision, typed.DrainEvidence, typed.ObservedAt = drain.ReplayRevision, drain.Evidence, cutoffAt
	invalid := typed
	invalid.DrainRevision++
	if _, err := repository.PreparePostgresReplicationCutoff(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		&invalid,
		cutoffAt,
	); err == nil {
		t.Fatal("typed cutoff accepted a different drain observation revision")
	}
	cutoff, err := repository.PreparePostgresReplicationCutoff(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		&typed,
		cutoffAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, cutoff.Change)
	markFixtureFirstVersion(store, ReceiptKey(ref.WorkID, 2))
	markFixtureFirstVersion(store, postgresReplicationCutoffKey(ref.WorkID))
	t.Run("interrupted_verify_final_data_before_grant", func(t *testing.T) {
		verifyInterruptedPostgresReplay(t, store, ref, false, false)
	})
	finalData, err := repository.PrepareGrant(ctx, ref, store.revision, 3, cutoffAt.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, finalData.Change)
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 3))
	t.Run("interrupted_verify_final_data_existing_grant", func(t *testing.T) {
		verifyInterruptedPostgresReplay(t, store, ref, true, false)
	})
	historical, err := repository.ReadPostgresReplicationWriterFenceObservation(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		cutoffAt.Add(2*time.Second),
	)
	if err != nil || historical.Observation != observation || historical.ReplayRevision != observedRevision ||
		historical.Evidence != report.Receipt.Proof || len(historical.Change.Mutations) != 0 {
		t.Fatalf("VerifyFinalData could not reopen the committed writer fence: %v", err)
	}
	replayedCutoff, err := repository.PreparePostgresReplicationCutoff(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		nil,
		cutoffAt.Add(2*time.Second),
	)
	if err != nil || len(replayedCutoff.Change.Mutations) != 0 ||
		!samePostgresReplicationCutoffReport(replayedCutoff.Report, typed) ||
		replayedCutoff.Receipt != report.Receipt {
		t.Fatalf("VerifyFinalData could not reopen exact WAL bytes: %v", err)
	}
	pending, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := pending.stateRevision
	candidate := change.PostgresReplicationCandidate{
		Runtime:       standby.Receipt.Observed,
		StreamingFrom: report.Receipt.Observed,
		Replay:        standby.Standby.Observation.Replay,
	}
	replayedProof, replayRef, err := change.VerifyPostgresReplicationReplay(pending.state.Plan, pending.state.Cutover,
		intent.Effect.Plan.ID, raw, candidate)
	if err != nil {
		t.Fatal(err)
	}
	verifyAt := cutoffAt.Add(3 * time.Second)
	replay := PostgresReplicationReplayReport{
		CutoffRevision: replayedCutoff.ReplayRevision,
		CutoffEvidence: finalCommit,
		Reference:      replayRef,
		Proof:          replayedProof,
		ObservedAt:     verifyAt,
	}
	ordinary := Report{
		GrantRevision: grantRevision,
		Receipt:       change.Receipt{Effect: finalData.Effect, Observed: finalData.Effect.Target, Proof: replayRef},
	}
	if _, err := repository.PrepareReceipt(ctx, ref, store.revision, ordinary, verifyAt); err == nil {
		t.Fatal("generic runtime change path accepted unsupported standby replay")
	}
	wrong := replay
	wrong.Reference = finalCommit
	if _, err := repository.PreparePostgresReplicationReplay(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		grantRevision,
		&wrong,
		verifyAt,
	); err == nil {
		t.Fatal("native replay treated the primary cutoff as standby catchup")
	}
	if _, err := repository.PreparePostgresReplicationReplay(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		grantRevision,
		nil,
		verifyAt,
	); err == nil {
		t.Fatal("lookup manufactured missing standby replay")
	}
	accepted, err := repository.PreparePostgresReplicationReplay(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		grantRevision,
		&replay,
		verifyAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, accepted.Change)
	markFixtureFirstVersion(store, ReceiptKey(ref.WorkID, 3))
	markFixtureFirstVersion(store, postgresReplicationReplayKey(ref.WorkID))
	sameReplay, err := repository.PreparePostgresReplicationReplay(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		grantRevision,
		nil,
		verifyAt,
	)
	if err != nil || len(sameReplay.Change.Mutations) != 0 || sameReplay.ReplayRevision != store.revision ||
		sameReplay.Evidence != replayRef {
		t.Fatalf("accepted standby replay was not idempotent: %v", err)
	}
	t.Run("interrupted_enable_after_forward_replay", func(t *testing.T) {
		verifyInterruptedPostgresEnableHistory(t, store, ref, ref.Executor, false)
	})
	verifyPostgresReplicationPrivatePromotion(t, store, repository, ref, verifyAt.Add(time.Second), authorityKey)
}
