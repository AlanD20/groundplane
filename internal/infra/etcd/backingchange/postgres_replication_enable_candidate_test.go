package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func verifyPostgresReplicationEnableCandidate(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	enableRevision, promotionRevision, shutdownRevision, storageRevision, createdRevision int64,
	started PreparedPostgresReplicationServingStarted,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	startedRevision := started.ReplayRevision
	if _, err := repository.PreparePostgresReplicationEnableCandidate(ctx, ref, store.revision, enableRevision, promotionRevision, shutdownRevision, storageRevision, createdRevision, startedRevision-1, at); err == nil {
		t.Fatal("foreign Start observation revision advanced EnableCandidate")
	}
	prepare := func() PreparedPostgresReplicationEnableCandidate {
		t.Helper()
		result, err := repository.PreparePostgresReplicationEnableCandidate(
			ctx,
			ref,
			store.revision,
			enableRevision,
			promotionRevision,
			shutdownRevision,
			storageRevision,
			createdRevision,
			startedRevision,
			at,
		)
		serving, generationErr := started.Grant.Created.Candidate.Generation()
		if err != nil || generationErr != nil || result.ReplayRevision != 0 || result.Receipt.Observed != serving ||
			result.Receipt.Observed == started.Grant.Effect.Target || result.Receipt.Effect != started.Grant.Effect ||
			result.Receipt.Proof != started.Evidence {
			t.Fatalf("verified Start did not yield the distinct serving generation: %v", err)
		}
		return result
	}
	first, competing := prepare(), prepare()
	for _, predecessor := range []string{postgresReplicationServingStartedKey(ref.WorkID), postgresReplicationStorageTransferObservationKey(ref.WorkID)} {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		putRollbackJoined(t, raced, predecessor, []byte("changed predecessor"))
		if result, err := raced.Transact(ctx, first.Change.Conditions, first.Change.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("modified %s raced EnableCandidate acknowledgement: %+v %v", predecessor, result, err)
		}
	}
	committed := store.commit(t, first.Change)
	markFixtureFirstVersion(store, ReceiptKey(ref.WorkID, 4))
	markFixtureFirstVersion(store, postgresReplicationEnableCandidateKey(ref.WorkID))
	if result, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("EnableCandidate acknowledgement was committed twice: %+v %v", result, err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != committed || loaded.state.Cutover.Pending != nil ||
		len(
			loaded.state.Cutover.Receipts,
		) != 4 || loaded.state.Cutover.Receipts[3] != first.Receipt || loaded.view.Checkpoint.Record.Sequence != 8 {
		t.Fatalf("EnableCandidate receipt was not published with native progress: %v", err)
	}
	nextAt := at.Add(time.Second)
	if loaded.state.Plan.Mode == change.Direct {
		t.Run("interrupted_direct_endpoint_after_forward_activation", func(t *testing.T) {
			replaced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
			actor := ref.Executor
			actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
			installPostgresReplicationInterruptionReplacement(t, replaced, actor)
			const key = "/test/forward-activation-postgres-direct-endpoint-session"
			session := []keyvalue.Condition{
				{Key: key, ModRevision: putRollbackJoined(t, replaced, key, []byte("current session"))},
			}
			verifyRecoveredDirectEndpoint(t, replaced, ref, actor, session, committed, started.Observation,
				loaded.view.Attempt.Attempt.Deadline.Add(time.Minute))
		})
		verifyPostgresReplicationDirectEndpoint(t, store, repository, ref, started, first.Receipt, nextAt)
		return
	}
	next, err := repository.PrepareGrant(ctx, ref, store.revision, 5, nextAt)
	if err != nil || next.Effect.Target != first.Receipt.Observed || next.Effect.Step != change.SwitchEndpoint {
		t.Fatalf("endpoint grant selected an identity other than the verified serving generation: %v", err)
	}
	store.commit(t, next.Change)
	ordinary := change.Receipt{
		Effect:                next.Effect,
		Observed:              next.Effect.Target,
		ObservedEndpointEpoch: next.Effect.EndpointEpoch,
		Proof:                 testInput("e"),
	}
	if _, err := repository.PrepareReceipt(ctx, ref, store.revision, Report{Receipt: ordinary, GrantRevision: store.revision}, nextAt); err == nil {
		t.Fatal("runtime change switched endpoint without its typed verification")
	}
	compacted := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	for key, versions := range compacted.records {
		compacted.records[key] = versions[len(versions)-1:]
	}
	reopened, err := NewRepository(compacted)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := reopened.PreparePostgresReplicationEnableCandidate(
		ctx,
		ref,
		compacted.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		createdRevision,
		startedRevision,
		nextAt,
	)
	if err != nil || len(replayed.Change.Mutations) != 0 || replayed.ReplayRevision != committed ||
		replayed.Receipt != first.Receipt ||
		replayed.Created != started.Grant.Created ||
		replayed.Started != started.Observation {
		t.Fatalf("EnableCandidate proof did not reopen after later checkpoint and history pruning: %v", err)
	}
	activated, err := reopened.load(ctx, ref, compacted.revision)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := reopened.readPostgresReplicationEnabledServing(ctx, ref, compacted.revision, activated, nextAt)
	if err != nil || projected.Receipt != replayed.Receipt || projected.Started != replayed.Started ||
		projected.Created != replayed.Created ||
		projected.ReplayRevision != replayed.ReplayRevision ||
		len(projected.Change.Mutations) != 0 {
		t.Fatalf("endpoint continuation did not open the accepted serving identity: %v", err)
	}
	putRollbackJoined(t, compacted, postgresReplicationServingStartedKey(ref.WorkID), []byte("changed Start"))
	if result, err := compacted.Transact(ctx, replayed.Change.Conditions, nil); err != nil || result.Succeeded {
		t.Fatalf("read-only replay failed to guard Start proof: %+v %v", result, err)
	}
	if _, err := reopened.PreparePostgresReplicationEnableCandidate(ctx, ref, compacted.revision, enableRevision, promotionRevision, shutdownRevision, storageRevision, createdRevision, startedRevision, nextAt); err == nil {
		t.Fatal("mismatched Start proof reopened")
	}
}
