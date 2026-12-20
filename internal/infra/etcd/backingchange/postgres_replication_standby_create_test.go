package backingchange

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
)

func verifyPostgresReplicationStandbyCreate(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	parentRevision int64,
	source PreparedPostgresReplicationProtectedSourceReceipt,
) PreparedPostgresReplicationStandbyCreated {
	t.Helper()
	ctx := t.Context()
	at := source.RecordedAt.Add(time.Second)
	if _, err := repository.ReadPostgresReplicationStandbyPreparation(ctx, ref, store.revision, parentRevision, at); err == nil {
		t.Fatal("standby preparation opened before Create")
	}
	basis := source.install.Basis
	preflight := change.PostgresReplicationStandbyCreatePreflight{
		MaterialRevision: source.install.MaterialRevision, MaterialEvidence: source.install.MaterialEvidence,
		SourceReceiptRevision: source.ReplayRevision, SourceReceiptEvidence: source.Evidence,
		NameVacant: true, AccessVolumeVacant: true, ObservedAt: at,
		Placement: change.PostgresReplicationStandbyPlacement{
			ImageReference: basis.Review.CandidateImage, ImageID: "sha256:" + strings.Repeat("6", 64),
			NetworkID: basis.Attached.Created.NetworkID, Address: basis.Bridge.StandbyAddress,
			StageVolume: basis.Seed.Launch.StageVolume, StageStorage: basis.Seed.Launch.StageStorage, DataStorage: basis.Seed.Data,
			ManifestSHA256: basis.Seed.ManifestSHA256, AccessVolume: "gp-pg-standby-access-" + strings.ToLower(ref.AttemptID),
			AccessStorage: change.PostgresStorageIdentity{
				Device: 1,
				Inode:  500,
			}, StandbyConfig: source.install.Materials.StandbyConfig,
		},
	}
	for _, mutate := range []func(*change.PostgresReplicationStandbyCreatePreflight){
		func(value *change.PostgresReplicationStandbyCreatePreflight) { value.SourceReceiptRevision-- },
		func(value *change.PostgresReplicationStandbyCreatePreflight) { value.MaterialEvidence = testInput("9") },
		func(value *change.PostgresReplicationStandbyCreatePreflight) { value.NameVacant = false },
		func(value *change.PostgresReplicationStandbyCreatePreflight) { value.AccessVolumeVacant = false },
		func(value *change.PostgresReplicationStandbyCreatePreflight) { value.Placement.StageStorage.Inode++ },
		func(value *change.PostgresReplicationStandbyCreatePreflight) { value.Placement.DataStorage.Inode++ },
		func(value *change.PostgresReplicationStandbyCreatePreflight) {
			value.Placement.AccessStorage = value.Placement.DataStorage
		},
		func(value *change.PostgresReplicationStandbyCreatePreflight) {
			value.Placement.Address = basis.Bridge.SourceAddress
		},
		func(value *change.PostgresReplicationStandbyCreatePreflight) {
			value.Placement.ImageReference = "postgres:16.12-alpine@sha256:" + strings.Repeat("f", 64)
		},
	} {
		bad := preflight
		mutate(&bad)
		if _, err := repository.PreparePostgresReplicationStandbyCreate(ctx, ref, store.revision, parentRevision, &bad, at); err == nil {
			t.Fatal("changed private placement obtained Create custody")
		}
	}
	prepare := func() PreparedPostgresReplicationStandbyCreate {
		grant, err := repository.PreparePostgresReplicationStandbyCreate(
			ctx,
			ref,
			store.revision,
			parentRevision,
			&preflight,
			at,
		)
		if err != nil || len(grant.Change.Mutations) != 1 || grant.ReplayRevision != 0 {
			t.Fatalf("private standby Create did not obtain a single grant: %v", err)
		}
		return grant
	}
	first, competing := prepare(), prepare()
	createdGrant := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationStandbyCreateKey(ref.WorkID))
	if result, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("private standby obtained duplicate Create grants: %+v %v", result, err)
	}
	observedAt := at.Add(3 * time.Second)
	replay, err := repository.PreparePostgresReplicationStandbyCreate(
		ctx,
		ref,
		store.revision,
		parentRevision,
		nil,
		observedAt,
	)
	if err != nil || len(replay.Change.Mutations) != 0 || replay.ReplayRevision != createdGrant ||
		replay.Preflight != preflight ||
		!replay.ExpiresAt.Equal(first.ExpiresAt) {
		t.Fatalf("reopened Create changed or reissued its admission: %v", err)
	}
	if _, err := repository.ReadPostgresReplicationStandbyPreparation(ctx, ref, store.revision, parentRevision, observedAt); err == nil {
		t.Fatal("standby preparation accepted an unobserved Create")
	}
	report := change.PostgresReplicationStandbyCreatedObservation{
		GrantRevision: createdGrant,
		ContainerID:   strings.Repeat("4", 64),
		Placement:     preflight.Placement,
		CreatedOnly:   true,
		CreatedAt:     at.Add(time.Second),
		ObservedAt:    observedAt,
	}
	for _, mutate := range []func(*change.PostgresReplicationStandbyCreatedObservation){
		func(value *change.PostgresReplicationStandbyCreatedObservation) {
			value.Placement.AccessStorage.Inode++
		},
		func(value *change.PostgresReplicationStandbyCreatedObservation) {
			value.ContainerID = basis.Seed.Launch.HelperContainerID
		},
		func(value *change.PostgresReplicationStandbyCreatedObservation) { value.CreatedOnly = false },
		func(value *change.PostgresReplicationStandbyCreatedObservation) { value.CreatedAt = first.RecordedAt },
		func(value *change.PostgresReplicationStandbyCreatedObservation) {
			value.CreatedAt, value.ObservedAt = first.ExpiresAt, first.ExpiresAt
		},
	} {
		bad := report
		mutate(&bad)
		if _, err := repository.PreparePostgresReplicationStandbyCreated(ctx, ref, store.revision, parentRevision, &bad, bad.ObservedAt); err == nil {
			t.Fatal("foreign or already-running standby satisfied Created custody")
		}
	}
	receipt, err := repository.PreparePostgresReplicationStandbyCreated(
		ctx,
		ref,
		store.revision,
		parentRevision,
		&report,
		observedAt,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 || receipt.Evidence.Validate() != nil {
		t.Fatalf("exact created-only observation was not recorded: %v", err)
	}
	receiptRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationStandbyCreatedKey(ref.WorkID))
	reopened, err := repository.PreparePostgresReplicationStandbyCreated(
		ctx,
		ref,
		store.revision,
		parentRevision,
		nil,
		observedAt.Add(time.Minute),
	)
	if err != nil || len(reopened.Change.Mutations) != 0 || reopened.ReplayRevision != receiptRevision ||
		reopened.Observation != report || reopened.Evidence != receipt.Evidence {
		t.Fatalf("immutable Create receipt did not replay: %v", err)
	}
	return reopened
}
