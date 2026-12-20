package backingchange

import (
	"maps"
	"net/netip"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresReplicationBridgeSettlement(
	t *testing.T,
	source *mvccStore,
	ref AttemptRef,
	replacement workexecution.Identity,
	observed change.PostgresReplicationPrivateBridgeRetirementObservation,
	receiptRevision int64,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, true)
	repository, bounded := protectedCleanupTestRepository(t, store, ref)
	index, err := recordcodec.Encode(
		"execution_slot",
		workqueue.Slot{TaskID: ref.TaskID, WorkItemID: ref.WorkID, AttemptID: ref.AttemptID},
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: workqueue.AttemptIndexKey(ref.WorkID, 1), Value: index,
	}}})
	initial, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	var report *change.PostgresReplicationPrivateBridgeRetirementObservation
	if receiptRevision == 0 {
		report = &observed
		if _, err := repository.PrepareInterruptedPostgresReplicationBridgeSettlement(ctx, ref, store.revision, replacement, nil, at); err == nil {
			t.Fatal("an unused retirement grant settled the Work")
		}
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationBridgeSettlement(
		ctx,
		ref,
		store.revision,
		replacement,
		report,
		at,
	)
	if err != nil || prepared.ReceiptRevision != receiptRevision || prepared.ReplayRevision != 0 ||
		prepared.Observation != observed || prepared.Evidence.Validate() != nil {
		t.Fatalf("could not settle exact bridge retirement: %+v %v", prepared, err)
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	raceKeys := append(postgresReplicationWALPolicyKeys(ref.WorkID), postgresReplicationSlotActionKey(ref.WorkID))
	if prepared.ProtectedSourceTLSRetiredRevision > 0 {
		raceKeys = append(
			raceKeys,
			postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID),
			postgresReplicationStandbyCreateKey(ref.WorkID),
		)
	}
	for _, key := range raceKeys {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: []byte("retained effect"),
		}}})
		if committed, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
			committed.Succeeded {
			t.Fatalf("retained effect %s raced retirement settlement: %+v %v", key, committed, err)
		}
	}
	var settled int64
	if prepared.ProtectedSourceTLSRetiredRevision > 0 {
		settled, err = repository.CommitInterruptedPostgresReplicationBridgeSettlement(ctx, prepared, nil)
		if err != nil {
			t.Fatal(err)
		}
		verifyProtectedCleanupTransactionArms(t, bounded)
	} else {
		settled = store.commit(t, prepared.Change)
	}
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, false)
	marker := postgresReplicationBridgeSettlementKey(ref.WorkID)
	markFixtureFirstVersion(store, marker)
	markFixtureFirstVersion(store, postgresReplicationBridgeRetiredKey(ref.WorkID))
	if receiptRevision == 0 {
		receiptRevision = settled
	}
	for _, lock := range initial.state.Locks {
		if store.at(hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID), settled) != nil {
			t.Fatal("settled bridge retained a lifecycle lock")
		}
	}
	view, err := repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, settled)
	if err != nil || view.ActiveAttempt || view.Attempt.Attempt.Outcome != workexecution.Failed ||
		view.Work.Item.Item.Cleanup != workexecution.CleanupNone || view.Checkpoint.Revision != initial.stateRevision {
		t.Fatalf("bridge cleanup changed original checkpoint or did not settle: %v", err)
	}
	finished := workqueue.FinishedWork{
		Task:         view.Work.Task,
		Items:        []workqueue.ItemSnapshot{view.Work.Item},
		ReadRevision: settled,
	}
	if _, err := repository.PrepareInstanceTaskFinish(ctx, finished); err != nil {
		t.Fatalf("Task rejected the exact terminal bridge evidence: %v", err)
	}
	allocator := networkreservations.NewPlanner(store)
	root := netip.MustParsePrefix("10.68.33.0/24")
	selection, err := allocator.ReviewPostgresReplicationBridge(ctx, root, ids.New(ids.KindNetwork), store.revision)
	if err != nil || selection.Topology.Subnet.String() != "10.68.33.0/29" {
		t.Fatalf("retired bridge subnet was not reusable: %+v %v", selection.Topology, err)
	}
	newOwner := ids.New(ids.KindWorkItem)
	reuse, err := allocator.PreparePostgresReplicationBridgeReservation(
		ctx,
		root,
		newOwner,
		selection.Topology,
		store.revision,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, reuse)
	defer keyvalue.ClearMutationValues(reuse.Mutations)
	replacement.Generation++
	installPostgresReplicationInterruptionReplacement(t, store, replacement)
	replay, err := repository.PrepareInterruptedPostgresReplicationBridgeSettlement(
		ctx,
		ref,
		store.revision,
		replacement,
		&observed,
		at.Add(time.Second),
	)
	if err != nil || replay.ReceiptRevision != receiptRevision || replay.ReplayRevision != settled ||
		replay.Evidence != prepared.Evidence || len(replay.Change.Mutations) != 0 {
		t.Fatalf("newer Agent did not reopen exact terminal evidence without mutation: %v", err)
	}
	assertPostgresReplicationBridgeReservation(t, store, newOwner, true)
	for _, requiredKey := range []string{
		postgresReplicationBridgeAttachObservationKey(ref.WorkID),
		postgresReplicationBridgeDetachKey(ref.WorkID),
		postgresReplicationBridgeDetachedKey(ref.WorkID),
		postgresReplicationSlotRecoveryObservationKey(ref.WorkID),
		postgresReplicationSeedHelperRetirementKey(ref.WorkID),
		postgresReplicationSeedHelperRetiredKey(ref.WorkID),
		postgresReplicationSlotRetirementKey(ref.WorkID),
		postgresReplicationSlotRetiredKey(ref.WorkID),
		postgresReplicationSeedStageRetirementKey(ref.WorkID),
		postgresReplicationSeedStageRetiredKey(ref.WorkID),
	} {
		if store.at(requiredKey, store.revision) == nil {
			continue
		}
		damaged := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		damaged.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationDelete, Key: requiredKey,
		}}})
		ledger, err := NewRepository(damaged)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ledger.PrepareInterruptedPostgresReplicationBridgeSettlement(ctx, ref, damaged.revision, replacement, &observed, at.Add(time.Second)); err == nil {
			t.Fatalf("settled replay succeeded without exact vacancy evidence %s", requiredKey)
		}
	}
	finished.ReadRevision = store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationDelete, Key: postgresReplicationBridgeRetiredKey(ref.WorkID),
	}}})
	if _, err := repository.PrepareInstanceTaskFinish(ctx, finished); err == nil {
		t.Fatal("terminal Task lost the exact physical retirement receipt")
	}
}
