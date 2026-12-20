package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyAdmittedSeedStageRetirement(t *testing.T, store *mvccStore, repo *Repository, ref AttemptRef,
	actor workexecution.Identity, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	scope, err := repo.ReadInterruptedPostgresReplicationAdmittedSeedStage(ctx, ref, store.revision, actor, at)
	if err != nil || scope.Grant.Revision != 0 || scope.RetiredRevision != 0 ||
		scope.SlotAbsenceRevision <= scope.SeedHelperRetiredRevision {
		t.Fatalf("admitted seed stage did not open after confirmed helper and Slot absence: %v", err)
	}
	before := change.PostgresReplicationAdmittedSeedStageObservation{
		OperationStorage: change.PostgresStorageIdentity{
			Device: scope.Launch.StageStorage.Device,
			Inode:  scope.Launch.StageStorage.Inode + 1,
		},
		StageStorage: scope.Launch.StageStorage, VolumePresent: true, Nonempty: true,
		HelperRemovedRevision: scope.SeedHelperRetiredRevision, SlotAbsenceRevision: scope.SlotAbsenceRevision, ObservedAt: at,
	}
	lookup, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedStage(ctx, ref, store.revision, actor, nil, at)
	if err != nil || !lookup.Absent || len(lookup.Change.Mutations) != 0 {
		t.Fatalf("lookup did not return read-only grant absence: %v", err)
	}
	wrong := before
	wrong.StageStorage.Inode += 2
	if _, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedStage(ctx, ref, store.revision, actor, &wrong, at); err == nil {
		t.Fatal("foreign payload inode obtained an admitted stage grant")
	}
	wrong = before
	wrong.HelperRemovedRevision--
	if _, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedStage(ctx, ref, store.revision, actor, &wrong, at); err == nil {
		t.Fatal("mismatched helper evidence obtained an admitted stage grant")
	}
	prepared, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedStage(
		ctx,
		ref,
		store.revision,
		actor,
		&before,
		at,
	)
	if err != nil || prepared.Grant.Replay || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("exact admitted stage grant failed: %v", err)
	}
	predecessors := []string{
		postgresReplicationAdmittedSeedRemovedKey(ref.WorkID), postgresReplicationSeedLaunchKey(ref.WorkID),
		postgresReplicationProtectedMaterialsKey(ref.WorkID),
	}
	if scope.ProtectedSourceTLSRetiredRevision > 0 {
		predecessors = append(predecessors, postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID))
	}
	for _, key := range predecessors {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: []byte("changed predecessor"),
		}}})
		if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("stage grant raced changed %s: %v", key, err)
		}
	}
	grantRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationAdmittedSeedStageKey(ref.WorkID))
	if _, err := repo.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("stage grant alone opened bridge detach")
	}
	replacement := actor
	replacement.Generation++
	installPostgresReplicationInterruptionReplacement(t, store, replacement)
	if _, err := repo.ReadInterruptedPostgresReplicationAdmittedSeedStage(ctx, ref, store.revision, replacement, at); err == nil {
		t.Fatal("replacement reopened the still-live stage grant")
	}
	after := prepared.Grant.ExpiresAt.Add(time.Second)
	replay, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedStage(
		ctx,
		ref,
		store.revision,
		replacement,
		nil,
		after,
	)
	if err != nil || replay.Grant.Observation != before || replay.Grant.Revision != grantRevision ||
		!replay.Grant.Replay || replay.ReplayRevision != grantRevision || len(replay.Change.Mutations) != 0 {
		t.Fatalf("replacement did not reopen only the exact stage grant: %v", err)
	}
	retired := change.PostgresReplicationAdmittedSeedStageRetired{
		GrantRevision: grantRevision,
		Actor:         replacement,
		ObservedAt:    after,
	}
	wrongReceipt := retired
	wrongReceipt.GrantRevision--
	if _, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedStageRetired(ctx, ref, store.revision, replacement, wrongReceipt, after); err == nil {
		t.Fatal("an unrelated grant published stage absence")
	}
	receipt, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedStageRetired(
		ctx,
		ref,
		store.revision,
		replacement,
		retired,
		after,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 {
		t.Fatalf("verified stage retirement failed: %v", err)
	}
	retiredRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationAdmittedSeedStageRetiredKey(ref.WorkID))
	late := after.Add(time.Minute)
	accepted, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedStageRetired(
		ctx,
		ref,
		store.revision,
		replacement,
		retired,
		late,
	)
	if err != nil || accepted.ReplayRevision != retiredRevision || accepted.Evidence != receipt.Evidence ||
		len(accepted.Change.Mutations) != 0 {
		t.Fatalf("the exact lost stage retirement acknowledgment did not replay: %v", err)
	}
	if scope.ProtectedSourceTLSRetiredRevision > 0 {
		reopened, err := repo.ReadInterruptedPostgresReplicationAdmittedSeedStage(
			ctx,
			ref,
			store.revision,
			replacement,
			late,
		)
		if err != nil || reopened.RetiredRevision != retiredRevision || reopened.RetiredEvidence != receipt.Evidence ||
			reopened.ProtectedSourceTLSRetiredRevision != scope.ProtectedSourceTLSRetiredRevision ||
			reopened.ProtectedSourceTLSRetiredEvidence != scope.ProtectedSourceTLSRetiredEvidence || reopened.Forward.FinishedAt != nil {
			t.Fatalf("reopened stage lost immutable TLS and stage retirement boundaries: %v", err)
		}
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: postgresReplicationStandbyCreateKey(ref.WorkID), Value: []byte("later standby"),
		}}})
		racedRepository, err := NewRepository(raced)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := racedRepository.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, raced.revision, replacement, late); err == nil {
			t.Fatal("bridge recovery accepted competing standby work after stage retirement")
		}
	}
	bridge, err := repo.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, store.revision, replacement, late)
	if err != nil || bridge.seedPredecessor.SeedStageRetiredRevision != retiredRevision ||
		bridge.seedPredecessor.SeedStageRetiredEvidence != receipt.Evidence ||
		bridge.seedPredecessor.SlotAbsenceRevision != scope.SlotAbsenceRevision || bridge.Forward.FinishedAt != nil ||
		bridge.ProtectedSourceTLSRetiredRevision != scope.ProtectedSourceTLSRetiredRevision ||
		bridge.ProtectedSourceTLSRetiredEvidence != scope.ProtectedSourceTLSRetiredEvidence {
		t.Fatalf("bridge cleanup did not retain the exact positive stage receipt as its predecessor: %v", err)
	}
	observed := change.PostgresReplicationBridgeAttachObservation{
		PostgresReplicationPrivateBridgeRetirementPreflight: change.PostgresReplicationPrivateBridgeRetirementPreflight{
			Scope: bridge.Created.Scope, NetworkID: bridge.Created.NetworkID, CreatedReceiptRevision: bridge.CreatedRevision,
			ServingNetworksSHA256: bridge.Created.ServingNetworksSHA256, ObservedAt: late,
		},
		AttachRevision: bridge.Attach.Revision, AttachedReceiptRevision: bridge.AttachedRevision, SourceEndpointID: bridge.Attached.SourceEndpointID,
	}
	observation, err := repo.PrepareInterruptedPostgresReplicationBridgeAttachObservation(
		ctx,
		ref,
		store.revision,
		replacement,
		observed,
		late,
	)
	if err != nil {
		t.Fatal(err)
	}
	observationRevision := store.commit(t, observation.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeAttachObservationKey(ref.WorkID))
	bridge, err = repo.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, store.revision, replacement, late)
	if err != nil || bridge.ObservationRevision != observationRevision ||
		bridge.ObservationEvidence != observation.Evidence {
		t.Fatalf("bridge readback lost its admitted stage lineage: %v", err)
	}
	verifyInterruptedSourceOnlyPostgresBridgeDetach(t, store, ref, replacement, bridge, late.Add(time.Second))
}
