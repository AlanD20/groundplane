package backingchange

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestInterruptedPostgresReplicationStandbyHistories(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, repo, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	first, err := repo.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verifyRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 1))
	installed, _, _, _ := commitTestPostgresReplicationWAL(t, store, repo, ref, verifyRevision, now)
	bridgeAt := installed.ObservedAt.Add(time.Second)
	commitStandbyTestBridge(t, store, repo, ref, verifyRevision, bridgeAt)
	at := bridgeAt.Add(time.Second)
	bridge, err := repo.loadPostgresReplicationBridgeProgress(ctx, ref, store.revision, verifyRevision, at)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repo.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	original := loaded.view.Attempt.Attempt
	intent, err := change.NewPostgresReplicationSlotIntent(
		original,
		first.Effect,
		bridge.Scope.Source,
		[16]byte{12},
		1024*1024*1024,
	)
	if err != nil {
		t.Fatal(err)
	}
	before := change.PostgresReplicationSlotPreflight{Intent: intent, SlotAbsent: true, ObservedAt: at,
		Source: postgres16protocol.ReplicationIdentity{
			SystemID: "886621221",
			Timeline: 1,
			FlushLSN: "0/1234",
		}, WALKeepLimit: installed.WALKeepLimit}
	action, err := repo.PreparePostgresReplicationSlotAdmission(ctx, ref, store.revision, verifyRevision, &before, at)
	if err != nil {
		t.Fatal(err)
	}
	slotRevision := store.commit(t, action.Change)
	markFixtureFirstVersion(store, postgresReplicationSlotActionKey(ref.WorkID))
	binding := verifyPostgresReplicationSlotReceipt(t, store, repo, ref, verifyRevision, slotRevision, before, at)
	seedLaunch := verifyPostgresReplicationSeedLaunch(
		t,
		store,
		repo,
		ref,
		verifyRevision,
		binding,
		at.Add(3*time.Second),
	)
	seed := verifyPostgresReplicationSeedReceipt(t, store, repo, ref, verifyRevision, binding, seedLaunch)
	source := commitInterruptedStandbyProtectedSource(t, store, repo, ref, verifyRevision, original.Deadline, seed)
	created := verifyPostgresReplicationStandbyCreate(t, store, repo, ref, verifyRevision, source)
	at = created.RecordedAt.Add(time.Second)
	prepared, err := repo.ReadPostgresReplicationStandbyPreparation(ctx, ref, store.revision, verifyRevision, at)
	if err != nil {
		t.Fatal(err)
	}
	private := prepared.Preparation
	request := change.PostgresReplicationStandbyLaunch{
		ContainerID: private.ContainerID, ImageID: private.ImageID, NetworkID: private.NetworkID,
		Address: private.StandbyAddress, ManifestSHA256: seed.Receipt.ManifestSHA256, SeedReceiptRevision: seed.ReplayRevision,
		ProtectedAccessRevision: prepared.ReplayRevision, ObservedAt: at,
	}
	standbyLaunch, err := repo.PreparePostgresReplicationStandbyLaunch(
		ctx,
		ref,
		store.revision,
		verifyRevision,
		&request,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	standbyLaunch.ReplayRevision = store.commit(t, standbyLaunch.Change)
	markFixtureFirstVersion(store, postgresReplicationStandbyLaunchKey(ref.WorkID))
	verifyInterruptedPostgresReplicationStandby(t, store, ref, verifyRevision, standbyLaunch)
}

func commitInterruptedStandbyProtectedSource(t *testing.T, store *mvccStore, repo *Repository, ref AttemptRef,
	verifyRevision int64, deadline time.Time, seed PreparedPostgresReplicationSeedReceipt,
) PreparedPostgresReplicationProtectedSourceReceipt {
	t.Helper()
	ctx := t.Context()
	digest := func(v string) string { return strings.Repeat(v, 64) }
	at := seed.RecordedAt.Add(time.Second)
	materials := PostgresReplicationProtectedMaterials{
		SourceConfig: testInput("1"), StandbyConfig: testInput("2"), ObservedAt: at,
		SourceFiles: change.PostgresReplicationSourceFileManifest{
			PriorHBA: digest("a"), PriorAuto: digest("b"), NextHBA: digest("c"), NextAuto: digest("d"),
			TLSFiles: [3]string{digest("e"), digest("f"), digest("1")},
		},
		TLS: change.PostgresReplicationTLSProof{
			RecipeSHA256: digest("3"), CASHA256: digest("4"), SourceSHA256: digest("5"), StandbySHA256: digest("6"),
			ExpiresAt: deadline.UTC().Truncate(time.Second),
		},
	}
	material, err := repo.PreparePostgresReplicationProtectedMaterials(
		ctx,
		ref,
		store.revision,
		verifyRevision,
		&materials,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	materialRevision := store.commit(t, material.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedMaterialsKey(ref.WorkID))
	request := PostgresReplicationProtectedSourceInstallRequest{
		MaterialRevision: materialRevision,
		MaterialEvidence: material.Evidence,
	}
	install, err := repo.PreparePostgresReplicationProtectedSourceInstall(
		ctx,
		ref,
		store.revision,
		verifyRevision,
		&request,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	installRevision := store.commit(t, install.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceInstallKey(ref.WorkID))
	slot := seed.Binding.SlotReceipt
	observation := PostgresReplicationProtectedSourceObservation{
		AdmissionRevision: installRevision, MaterialEvidence: material.Evidence, SourceConfig: materials.SourceConfig,
		Role: slot.Intent.Slot, Source: slot.Source, InstalledAt: at.Add(time.Second),
		ConfigLoadedAt: at.Add(2 * time.Second), ObservedAt: at.Add(3 * time.Second),
	}
	receipt, err := repo.PreparePostgresReplicationProtectedSourceReceipt(
		ctx,
		ref,
		store.revision,
		verifyRevision,
		&observation,
		observation.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	receipt.ReplayRevision = store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceReceiptKey(ref.WorkID))
	return receipt
}
