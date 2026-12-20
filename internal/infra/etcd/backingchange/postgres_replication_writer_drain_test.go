package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
)

func verifyPostgresReplicationWriterDrain(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	fenceRevision int64,
	fence PreparedPostgresReplicationWriterFenceObservation,
) PreparedPostgresReplicationWriterDrainObservation {
	t.Helper()
	ctx := t.Context()
	at := fence.RecordedAt.Add(time.Second)
	intent := change.PostgresReplicationWriterDrainIntent{Fence: fence.Observation.Intent,
		IsolationRevision: fence.ReplayRevision, IsolationEvidence: fence.Evidence}
	preflight := change.PostgresReplicationWriterDrainPreflight{
		Intent:                 intent,
		NoLocalWriters:         true,
		NoPreparedTransactions: true,
		NoLogicalWriters:       true,
		ObservedAt:             at,
		Backends: []change.PostgresReplicationWriterBackend{
			{PID: 41, StartedAt: at.Add(-time.Hour).Truncate(time.Microsecond)},
			{PID: 52, StartedAt: at.Add(-time.Minute).Truncate(time.Microsecond)},
		},
	}
	if _, err := repository.PreparePostgresReplicationWriterDrain(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		nil,
		at,
	); err == nil {
		t.Fatal("missing drain grant was returned from lookup")
	}
	for _, invalid := range []func(*change.PostgresReplicationWriterDrainPreflight){
		func(value *change.PostgresReplicationWriterDrainPreflight) { value.Backends = nil },
		func(value *change.PostgresReplicationWriterDrainPreflight) {
			value.Backends[1].PID = value.Backends[0].PID
		},
		func(value *change.PostgresReplicationWriterDrainPreflight) {
			value.Backends[0].StartedAt = at.Add(time.Second)
		},
		func(value *change.PostgresReplicationWriterDrainPreflight) {
			value.Backends[0].StartedAt = at.Add(-time.Hour).Add(time.Nanosecond)
		},
		func(value *change.PostgresReplicationWriterDrainPreflight) {
			value.Backends = make([]change.PostgresReplicationWriterBackend, change.MaximumPostgresReplicationDrainBackends+1)
			for index := range value.Backends {
				value.Backends[index] = change.PostgresReplicationWriterBackend{PID: int32(index + 1), StartedAt: at.Truncate(time.Microsecond)}
			}
		},
		func(value *change.PostgresReplicationWriterDrainPreflight) { value.NoLocalWriters = false },
		func(value *change.PostgresReplicationWriterDrainPreflight) { value.NoPreparedTransactions = false },
		func(value *change.PostgresReplicationWriterDrainPreflight) { value.NoLogicalWriters = false },
		func(value *change.PostgresReplicationWriterDrainPreflight) { value.Intent.IsolationRevision-- },
	} {
		bad := preflight
		bad.Backends = slices.Clone(bad.Backends)
		invalid(&bad)
		if _, err := repository.PreparePostgresReplicationWriterDrain(
			ctx,
			ref,
			store.revision,
			fenceRevision,
			&bad,
			at,
		); err == nil {
			t.Fatal("invalid backend census acquired SQL drain authority")
		}
	}
	prepare := func() PreparedPostgresReplicationWriterDrain {
		t.Helper()
		result, err := repository.PreparePostgresReplicationWriterDrain(
			ctx,
			ref,
			store.revision,
			fenceRevision,
			&preflight,
			at,
		)
		if err != nil || len(result.Change.Mutations) != 1 || result.Grant.Replay ||
			!result.Grant.Preflight.Equal(preflight) {
			t.Fatalf("positive remote census did not get one bounded drain: %v", err)
		}
		return result
	}
	first, competing := prepare(), prepare()
	empty := change.PostgresReplicationWriterDrainObservation{
		Intent:                 intent,
		NoRemoteWriters:        true,
		NoLocalWriters:         true,
		NoPreparedTransactions: true,
		NoLogicalWriters:       true,
		ObservedAt:             at,
	}
	verifyPostgresReplicationWriterDrainNoOp(t, store, repository, ref, fenceRevision, first, empty)
	committed := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationWriterDrainKey(ref.WorkID))
	t.Run("interrupted_writer_fence_drain_admitted", func(t *testing.T) {
		verifyInterruptedPostgresReplicationWriterFence(
			t,
			store,
			ref,
			fenceRevision,
			fence.Grant.Revision,
			fence.ReplayRevision,
			committed,
			0,
			nil,
		)
	})
	if result, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("same client backend batch received duplicate drain authority: %+v %v", result, err)
	}
	replayed, err := repository.PreparePostgresReplicationWriterDrain(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		nil,
		first.Grant.ExpiresAt.Add(time.Second),
	)
	if err != nil || len(replayed.Change.Mutations) != 0 || !replayed.Grant.Replay ||
		replayed.Grant.Revision != committed ||
		!replayed.Grant.Preflight.Equal(preflight) {
		t.Fatalf("exact retained drain could not reopen read-only: %v", err)
	}
	reusedPID := preflight
	reusedPID.Backends = slices.Clone(preflight.Backends)
	reusedPID.Backends[0].StartedAt = reusedPID.Backends[0].StartedAt.Add(time.Second)
	if _, err := repository.PreparePostgresReplicationWriterDrain(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		&reusedPID,
		at,
	); err == nil {
		t.Fatal("reused PID substituted its backend_start on replay")
	}
	empty.ObservedAt = first.Grant.ExpiresAt.Add(time.Second)
	if _, err := repository.PreparePostgresReplicationWriterDrainObservation(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		&empty,
		empty.ObservedAt,
	); err == nil {
		t.Fatal("no-op bypassed an existing drain grant")
	}
	empty.GrantRevision = committed
	receipt, err := repository.PreparePostgresReplicationWriterDrainObservation(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		&empty,
		empty.ObservedAt,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 || receipt.Evidence.Validate() != nil {
		t.Fatalf("empty readback after consumed drain did not settle: %v", err)
	}
	recorded := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationWriterDrainObservationKey(ref.WorkID))
	saved, err := repository.ReadPostgresReplicationWriterDrainObservation(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		empty.ObservedAt.Add(time.Minute),
	)
	if err != nil || len(saved.Change.Mutations) != 0 || saved.ReplayRevision != recorded ||
		saved.Evidence != receipt.Evidence ||
		saved.Isolation.Evidence != fence.Evidence ||
		saved.Observation != empty {
		t.Fatalf("drain readback lost exact immutable isolation or census: %v", err)
	}
	return saved
}

func verifyPostgresReplicationWriterDrainNoOp(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	fenceRevision int64,
	preparedGrant PreparedPostgresReplicationWriterDrain,
	empty change.PostgresReplicationWriterDrainObservation,
) {
	t.Helper()
	ctx := t.Context()
	prepared, err := repository.PreparePostgresReplicationWriterDrainObservation(
		ctx,
		ref,
		store.revision,
		fenceRevision,
		&empty,
		empty.ObservedAt,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant != nil {
		t.Fatalf("empty census did not prepare a no-op receipt: %v", err)
	}
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	reopened, err := NewRepository(raced)
	if err != nil {
		t.Fatal(err)
	}
	recorded := raced.commit(t, prepared.Change)
	markFixtureFirstVersion(raced, postgresReplicationWriterDrainObservationKey(ref.WorkID))
	if result, err := raced.Transact(
		ctx,
		preparedGrant.Change.Conditions,
		preparedGrant.Change.Mutations,
	); err != nil ||
		result.Succeeded {
		t.Fatalf("positive drain raced a completed no-op receipt: %+v %v", result, err)
	}
	saved, err := reopened.ReadPostgresReplicationWriterDrainObservation(
		ctx,
		ref,
		raced.revision,
		fenceRevision,
		empty.ObservedAt.Add(time.Minute),
	)
	if err != nil || len(saved.Change.Mutations) != 0 || saved.ReplayRevision != recorded || saved.Grant != nil ||
		saved.Evidence != prepared.Evidence || saved.Observation != empty {
		t.Fatalf("no-op replay did not reopen its exact empty census: %v", err)
	}
	t.Run("interrupted_writer_fence_no_op_census", func(t *testing.T) {
		verifyInterruptedPostgresReplicationWriterFence(t, raced, ref, fenceRevision, saved.Isolation.Grant.Revision,
			saved.Isolation.ReplayRevision, 0, recorded, nil)
	})
}
