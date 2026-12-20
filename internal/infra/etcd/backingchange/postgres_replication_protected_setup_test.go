package backingchange

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
)

func verifyPostgresReplicationProtectedSetup(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	parentRevision int64,
	seed PreparedPostgresReplicationSeedReceipt,
) PreparedPostgresReplicationProtectedSourceReceipt {
	t.Helper()
	ctx := t.Context()
	loaded, err := repository.load(ctx, ref, parentRevision)
	if err != nil {
		t.Fatal(err)
	}
	at := seed.RecordedAt.Add(time.Second)
	if _, err := repository.PreparePostgresReplicationProtectedSourceInstall(ctx, ref, store.revision, parentRevision, nil, at); err == nil {
		t.Fatal("looked up source install before protected material was recorded")
	}
	materials := PostgresReplicationProtectedMaterials{
		SourceConfig: testInput("1"), StandbyConfig: testInput("2"), ObservedAt: at,
		SourceFiles: change.PostgresReplicationSourceFileManifest{
			PriorHBA: strings.Repeat(
				"a",
				64,
			), PriorAuto: strings.Repeat("b", 64), NextHBA: strings.Repeat("c", 64), NextAuto: strings.Repeat("d", 64),
			TLSFiles: [3]string{strings.Repeat("e", 64), strings.Repeat("f", 64), strings.Repeat("1", 64)},
		},
		TLS: change.PostgresReplicationTLSProof{
			RecipeSHA256:  strings.Repeat("3", 64),
			CASHA256:      strings.Repeat("4", 64),
			SourceSHA256:  strings.Repeat("5", 64),
			StandbySHA256: strings.Repeat("6", 64),
			ExpiresAt:     loaded.view.Attempt.Attempt.Deadline.UTC().Truncate(time.Second),
		},
	}
	bad := materials
	bad.TLS.ExpiresAt = materials.TLS.ExpiresAt.Add(time.Second)
	if _, err := repository.PreparePostgresReplicationProtectedMaterials(ctx, ref, store.revision, parentRevision, &bad, at); err == nil {
		t.Fatal("foreign cert cutoff reached protected material custody")
	}
	bad = materials
	bad.SourceFiles.NextAuto = bad.SourceFiles.PriorAuto
	if _, err := repository.PreparePostgresReplicationProtectedMaterials(ctx, ref, store.revision, parentRevision, &bad, at); err == nil {
		t.Fatal("unchanged proposed source file reached protected material custody")
	}
	prepared, err := repository.PreparePostgresReplicationProtectedMaterials(
		ctx,
		ref,
		store.revision,
		parentRevision,
		&materials,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	materialRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedMaterialsKey(ref.WorkID))
	request := PostgresReplicationProtectedSourceInstallRequest{
		MaterialRevision: materialRevision,
		MaterialEvidence: prepared.Evidence,
	}
	wrong := request
	wrong.MaterialEvidence.SHA256 = strings.Repeat("7", 64)
	if _, err := repository.PreparePostgresReplicationProtectedSourceInstall(ctx, ref, store.revision, parentRevision, &wrong, at); err == nil {
		t.Fatal("source install accepted other material")
	}
	prepare := func() PreparedPostgresReplicationProtectedSourceInstall {
		grant, err := repository.PreparePostgresReplicationProtectedSourceInstall(
			ctx,
			ref,
			store.revision,
			parentRevision,
			&request,
			at,
		)
		if err != nil || len(grant.Change.Mutations) != 1 || grant.ReplayRevision != 0 {
			t.Fatalf("one-use protected install was not prepared: %v", err)
		}
		return grant
	}
	first, competing := prepare(), prepare()
	grantRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceInstallKey(ref.WorkID))
	if result, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("two calls issued the same host mutation: %+v %v", result, err)
	}
	verifyInterruptedPostgresReplicationProtectedSource(
		t,
		store,
		ref,
		loaded.view.Attempt.Attempt.Deadline,
		grantRevision,
		0,
		PostgresReplicationProtectedSourceObservation{},
	)
	observedAt := at.Add(3 * time.Second)
	slot := seed.Binding.SlotReceipt
	report := PostgresReplicationProtectedSourceObservation{
		AdmissionRevision: grantRevision,
		MaterialEvidence:  prepared.Evidence,
		SourceConfig:      materials.SourceConfig,
		Role:              slot.Intent.Slot,
		Source:            slot.Source,
		InstalledAt:       at.Add(time.Second),
		ConfigLoadedAt:    at.Add(2 * time.Second),
		ObservedAt:        observedAt,
	}
	late := report
	late.ConfigLoadedAt, late.ObservedAt = first.ExpiresAt, first.ExpiresAt
	if _, err := repository.PreparePostgresReplicationProtectedSourceReceipt(ctx, ref, store.revision, parentRevision, &late, late.ObservedAt); err == nil {
		t.Fatal("reload outside the original dispatch window satisfied protected source setup")
	}
	receipt, err := repository.PreparePostgresReplicationProtectedSourceReceipt(
		ctx,
		ref,
		store.revision,
		parentRevision,
		&report,
		observedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	receiptRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceReceiptKey(ref.WorkID))
	verifyInterruptedPostgresReplicationProtectedSource(
		t,
		store,
		ref,
		loaded.view.Attempt.Attempt.Deadline,
		grantRevision,
		receiptRevision,
		report,
	)
	replayed, err := repository.PreparePostgresReplicationProtectedSourceReceipt(
		ctx,
		ref,
		store.revision,
		parentRevision,
		nil,
		observedAt.Add(time.Minute),
	)
	if err != nil || replayed.ReplayRevision != receiptRevision || len(replayed.Change.Mutations) != 0 ||
		replayed.Observation != report ||
		replayed.Evidence != receipt.Evidence {
		t.Fatalf("exact source install readback did not replay without writes: %v", err)
	}
	return replayed
}
