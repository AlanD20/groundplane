package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedWALAfterBridge(
	t *testing.T,
	store *mvccStore,
	ref AttemptRef,
	verify int64,
	now time.Time,
) {
	t.Helper()
	ctx := t.Context()
	repo, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	at := now.Add(2 * time.Second)
	scope, err := repo.loadPostgresReplicationBridgeScope(ctx, ref, store.revision, verify, at)
	if err != nil {
		t.Fatal(err)
	}
	createRequest := change.PostgresReplicationPrivateBridgePreflight{Action: change.PostgresReplicationBridgeCreate,
		Scope: scope.Ref, Source: scope.Source, ServingNetworksSHA256: strings.Repeat("c", 64), ObservedAt: at}
	create := commitTestPostgresReplicationBridgeGrant(t, store, repo, ref, verify, createRequest, at)
	created := change.PostgresReplicationCreatedPrivateBridge{Scope: scope.Ref, CreateRevision: create.Revision,
		NetworkID: strings.Repeat(
			"d",
			64,
		), CreatedAt: at.Add(time.Millisecond), ObservedAt: at.Add(2 * time.Millisecond),
		ServingNetworksSHA256: createRequest.ServingNetworksSHA256}
	before, err := repo.PreparePostgresReplicationPrivateBridgeCreated(
		ctx,
		ref,
		store.revision,
		verify,
		&created,
		created.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	createdRevision := store.commit(t, before.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeKeys(ref.WorkID)[1])

	actor := ref.Executor
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	after := scope.Forward.Deadline.Add(time.Second)
	if _, err := repo.ReadInterruptedPostgresReplicationWAL(ctx, ref, store.revision, actor, after); err == nil {
		t.Fatal("WAL recovery opened before exact bridge retirement")
	}
	request := change.PostgresReplicationPrivateBridgeRetirementPreflight{
		Scope:                  scope.Ref,
		NetworkID:              created.NetworkID,
		CreatedReceiptRevision: createdRevision,
		ServingNetworksSHA256:  created.ServingNetworksSHA256,
		ObservedAt:             after,
	}
	remove, err := repo.PrepareInterruptedPostgresReplicationBridgeRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		&request,
		after,
	)
	if err != nil {
		t.Fatal(err)
	}
	removeRevision := store.commit(t, remove.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeRetirementKey(ref.WorkID))
	bridge := change.PostgresReplicationPrivateBridgeRetirementObservation{
		Scope: request.Scope, NetworkID: request.NetworkID, CreatedReceiptRevision: request.CreatedReceiptRevision,
		ServingNetworksSHA256: request.ServingNetworksSHA256, ObservedAt: after.Add(time.Second),
		Removed: true, GrantRevision: removeRevision,
	}
	verifyInterruptedBridgeWALHandoff(t, store, repo, ref, actor, bridge)
}

func verifyInterruptedBridgeWALHandoff(t *testing.T, store *mvccStore, repo *Repository, ref AttemptRef,
	actor workexecution.Identity, bridge change.PostgresReplicationPrivateBridgeRetirementObservation,
) {
	t.Helper()
	ctx := t.Context()
	if store.at(postgresReplicationStandbyAccessRetiredKey(ref.WorkID), store.revision) != nil {
		repo, _ = protectedCleanupTestRepository(t, store, ref)
	}
	pending, err := repo.PrepareInterruptedPostgresReplicationBridgeSettlement(
		ctx,
		ref,
		store.revision,
		actor,
		&bridge,
		bridge.ObservedAt,
	)
	receiptKey := postgresReplicationBridgeRetiredKey(ref.WorkID)
	if err != nil || len(pending.Change.Mutations) != 1 || pending.Change.Mutations[0].Key != receiptKey {
		t.Fatalf("bridge cleanup should commit only its own receipt while WAL is held: %v", err)
	}
	var bridgeReceipt int64
	if pending.StandbyAccessRetiredRevision > 0 {
		bridgeReceipt, err = repo.CommitInterruptedPostgresReplicationBridgeSettlement(ctx, pending, nil)
		if err != nil {
			t.Fatalf("bridge receipt failed its retained standby custody CAS: %v", err)
		}
	} else {
		bridgeReceipt = store.commit(t, pending.Change)
	}
	markFixtureFirstVersion(store, receiptKey)
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, true)
	active, err := repo.load(ctx, ref, store.revision)
	if err != nil || active.view.Attempt.Attempt.FinishedAt != nil {
		t.Fatalf("bridge cleanup incorrectly completed WAL Work: %v", err)
	}
	for _, claim := range active.view.Work.Item.Item.Claims {
		if store.at(workqueue.ClaimKey(claim), store.revision) == nil {
			t.Fatalf("bridge cleanup released the WAL claim: %v", claim)
		}
	}
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	after := bridge.ObservedAt.Add(time.Second)
	ack, err := repo.PrepareInterruptedPostgresReplicationBridgeSettlement(
		ctx,
		ref,
		store.revision,
		actor,
		&bridge,
		after,
	)
	if err != nil || ack.ReplayRevision != bridgeReceipt || ack.Evidence != pending.Evidence ||
		len(ack.Change.Mutations) != 0 {
		t.Fatalf("replacement could not reopen exact retired bridge: %v", err)
	}
	recovery, err := repo.ReadInterruptedPostgresReplicationWAL(ctx, ref, store.revision, actor, after)
	if err != nil || recovery.BridgeRetiredRevision != bridgeReceipt ||
		recovery.BridgeRetiredEvidence != pending.Evidence ||
		recovery.StandbyAccessRetiredRevision != pending.StandbyAccessRetiredRevision ||
		recovery.StandbyAccessRetiredEvidence != pending.StandbyAccessRetiredEvidence ||
		recovery.ProtectedSourceTLSRetiredRevision != pending.ProtectedSourceTLSRetiredRevision ||
		recovery.ProtectedSourceTLSRetiredEvidence != pending.ProtectedSourceTLSRetiredEvidence {
		t.Fatalf("WAL scope did not pin the committed bridge receipt: %v", err)
	}
	verifyPostgresReplicationWALBridgeCAS(t, store, ref, recovery, after)
	installed := recovery.Installed
	observation := change.PostgresReplicationWALRecoveryObservation{InstallRevision: installed.GrantRevision,
		Custody: change.PostgresReplicationWALFileCustody{
			State:     change.PostgresReplicationWALPublished,
			PriorFile: installed.PriorFile,
			NextFile:  installed.ActiveFile,
			StagedAt:  recovery.Grant.Policy.ObservedAt,
		},
		Source: installed.Source, ActiveLimit: installed.WALKeepLimit, ConfigLoadedAt: installed.ConfigLoadedAt, ObservedAt: after,
	}
	stale := observation
	stale.ObservedAt = bridge.ObservedAt.Add(-time.Nanosecond)
	if _, err := repo.PrepareInterruptedPostgresReplicationWALObservation(ctx, ref, store.revision, actor, stale, after); err == nil {
		t.Fatal("WAL recovery accepted a physical observation taken before the bridge was removed")
	}
	verifyInterruptedWALUndo(t, store, repo, ref, actor, observation, after, &bridge)
}

func verifyPostgresReplicationWALBridgeCAS(
	t *testing.T,
	store *mvccStore,
	ref AttemptRef,
	scope InterruptedPostgresReplicationWAL,
	at time.Time,
) {
	t.Helper()
	for _, key := range []string{postgresReplicationBridgeRetiredKey(ref.WorkID), postgresReplicationProtectedSourceInstallKey(ref.WorkID),
		postgresReplicationStandbyCreateKey(ref.WorkID)} {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		raced.commit(
			t,
			workqueue.Change{
				Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: []byte("raced phase")}},
			},
		)
		repo, err := NewRepository(raced)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.ConfirmGrantReplay(t.Context(), scope.Conditions); err == nil {
			t.Fatalf("WAL scope did not fence the racing phase: %s", key)
		}
		if _, err := repo.ReadInterruptedPostgresReplicationWAL(t.Context(), ref, raced.revision, scope.Replacement, at); err == nil {
			t.Fatalf("WAL recovery accepted the racing phase: %s", key)
		}
	}
}
