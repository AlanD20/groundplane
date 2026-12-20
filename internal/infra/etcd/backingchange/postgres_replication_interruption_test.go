package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresReplicationInterruptionSeparatesEmptyAndAdmittedAttempt(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	empty := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	index := store.commit(t, grant.Change)
	current := ref.Executor
	current.Generation++
	current.AgentID = ids.New(ids.KindAgent)
	at := now.Add(2 * time.Hour)
	for _, test := range []struct {
		name  string
		store *mvccStore
		phase PostgresReplicationInterruptionPhase
		grant int64
	}{
		{name: "before effect", store: empty, phase: PostgresReplicationInterruptedBeforeGrant},
		{name: "already admitted", store: store, phase: PostgresReplicationInterruptedVerifyCandidate, grant: index},
	} {
		t.Run(test.name, func(t *testing.T) {
			replacementRevision := installPostgresReplicationInterruptionReplacement(t, test.store, current)
			repository, err := NewRepository(test.store)
			if err != nil {
				t.Fatal(err)
			}
			status, err := repository.ReadPostgresReplicationInterruption(ctx, ref, test.store.revision, current, at)
			if err != nil || status.Phase != test.phase || status.GrantRevision != test.grant ||
				status.CheckpointRevision != test.grant ||
				status.ReceiptRevision != 0 ||
				!slices.Contains(
					status.Conditions,
					keyvalue.Condition{Key: GrantKey(ref.WorkID, 1), ModRevision: test.grant},
				) ||
				!slices.Contains(
					status.Conditions,
					keyvalue.Condition{Key: workqueue.ExecutorKey(current), ModRevision: replacementRevision},
				) {
				t.Fatalf(
					"incorrect interruption boundary: phase %s, grant %d, error %v",
					status.Phase,
					status.GrantRevision,
					err,
				)
			}
			foreign := current
			foreign.AgentID = ids.New(ids.KindAgent)
			if _, err := repository.ReadPostgresReplicationInterruption(ctx, ref, test.store.revision, foreign, at); err == nil {
				t.Fatal("foreign replacement read the interrupted assignment")
			}
			if err := repository.ConfirmGrantReplay(ctx, status.Conditions); err != nil {
				t.Fatal(err)
			}
			installPostgresReplicationInterruptionReplacement(t, test.store, current)
			if err := repository.ConfirmGrantReplay(ctx, status.Conditions); err == nil {
				t.Fatal("stale executor observation survived replacement update")
			}
		})
	}
}

func installPostgresReplicationInterruptionReplacement(
	t *testing.T,
	store *mvccStore,
	identity workexecution.Identity,
) int64 {
	t.Helper()
	raw, err := workqueue.EncodeExecutor(workqueue.ExecutorRecord{
		Identity: identity, ProcessGeneration: [16]byte{2}, Ready: true, Capacity: 1,
		MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1, Operations: []workexecution.Operation{workexecution.BackingChange},
	})
	if err != nil {
		t.Fatal(err)
	}
	return store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: workqueue.ExecutorKey(identity), Value: raw,
	}}})
}

func verifyInterruptedPostgresReplicationRestart(t *testing.T, store *mvccStore, ref AttemptRef, servingRevision,
	grantRevision, receiptRevision int64, proof workexecution.Input, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	branch := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	replacement := ref.Executor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), replacement.Generation+1
	installPostgresReplicationInterruptionReplacement(t, branch, replacement)
	repository, err := NewRepository(branch)
	if err != nil {
		t.Fatal(err)
	}
	status, err := repository.ReadPostgresReplicationInterruption(ctx, ref, branch.revision, replacement, at)
	if err != nil || status.Phase != PostgresReplicationInterruptedPublication ||
		status.CheckpointRevision != servingRevision || status.GrantRevision != grantRevision ||
		status.ReceiptRevision != receiptRevision || status.ReceiptProof != proof {
		t.Fatalf(
			"interrupted PostgreSQL changed the exact terminal proof: %s %d %v",
			status.Phase,
			status.ReceiptRevision,
			err,
		)
	}
	if err := repository.ConfirmGrantReplay(ctx, status.Conditions); err != nil {
		t.Fatal(err)
	}
	ordinary, err := repository.work.ReadResult(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.ReadInterruptedPostgresReplicationSettlementRuntime(ctx, ordinary, replacement, proof, at); err == nil {
		t.Fatal("reading an old assignment conferred publication authority")
	}
	retained, err := repository.work.ReadResult(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, true)
	if err != nil {
		t.Fatal(err)
	}
	selected, err := repository.ReadInterruptedPostgresReplicationSettlementRuntime(
		ctx,
		retained,
		replacement,
		proof,
		at,
	)
	if err != nil || selected.Runtime == nil ||
		selected.Runtime.GetCompose().GetArtifactId() != selected.Restart.Serving.Candidate.Prepared.ArtifactID ||
		selected.RestartRev != receiptRevision ||
		!selected.RestartGrant.Replay {
		t.Fatalf("receipt-only result did not reopen its exact runtime and restart proof: %v", err)
	}
	if _, err := repository.ReadInterruptedPostgresReplicationSettlementRuntime(ctx, retained, replacement, status.settled.RestartGrant.OriginalRetiredProof, at); err == nil {
		t.Fatal("original stop receipt authorized terminal publication")
	}
	if _, _, err := repository.ReadPostgresReplicationRuntimeInput(ctx, ref, retained.Work.ReadRevision); err == nil {
		t.Fatal("receipt-only result reopened the Agent's live input route")
	}
	branch.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationDelete, Key: postgresReplicationOriginalRetiredKey(ref.WorkID),
	}}})
	if _, err := repository.ReadPostgresReplicationInterruption(ctx, ref, branch.revision, replacement, at); err == nil {
		t.Fatal("terminal restart proof reopened without the original stop")
	}
	if err := repository.ConfirmGrantReplay(ctx, status.Conditions); err == nil {
		t.Fatal("stale comparison survived the lost original stop")
	}
	if err := repository.ConfirmGrantReplay(ctx, selected.Conditions); err == nil {
		t.Fatal("stale publication comparisons survived losing the original stop")
	}
}
