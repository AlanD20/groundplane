package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// Reopen the object identities through the forward cutoff's verified standby
// and the exact records it consumed. A closed-name match alone cannot grant
// cleanup of a replication role, slot or seed helper.
func (repository *Repository) readPostgresReplicationRollbackCleanup(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	fence change.PostgresReplicationWriterFenceObservation,
	at time.Time,
) (change.PostgresRollbackReplicationCleanup, []keyvalue.Condition, error) {
	var zero change.PostgresRollbackReplicationCleanup
	verified, err := repository.readPostgresReplicationVerifiedStandby(ctx, ref, loaded, at)
	if err != nil {
		return zero, nil, err
	}
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	keys := []string{
		postgresReplicationSlotActionKey(workID),
		postgresReplicationSlotReceiptKey(workID),
		postgresReplicationSeedReceiptKey(workID),
		postgresReplicationProtectedMaterialsKey(workID),
		postgresReplicationProtectedSourceInstallKey(workID),
		postgresReplicationProtectedSourceReceiptKey(workID),
		postgresReplicationStandbyCreateKey(workID),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	standby := verified.Standby
	guards := make([]keyvalue.Condition, len(keys))
	previous := standby.VerifyCandidateRevision
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.Version != 1 || row.ModRevision <= previous ||
			row.ModRevision >= standby.CreatedRevision {
			return zero, nil, invalidPostgresReplicationRollbackPublication()
		}
		guards[index] = keyvalue.Condition{Key: row.Key, ModRevision: row.ModRevision}
		previous = row.ModRevision
	}
	if rows[2].ModRevision != standby.Preparation.SeedReceiptRevision ||
		rows[6].ModRevision != standby.Created.GrantRevision {
		return zero, nil, invalidPostgresReplicationRollbackPublication()
	}
	slot, err := openPostgresReplicationRollbackSlot(
		ref,
		revision,
		verified,
		*loaded.state.Plan.PriorRuntime,
		rows[0],
		rows[1],
	)
	if err != nil {
		return zero, nil, err
	}
	cleanup, err := openPostgresReplicationRollbackSource(ref, revision, verified, slot, rows[1:], at)
	if err != nil {
		return zero, nil, err
	}
	if cleanup.ValidateForward(loaded.state.Plan.Operation, &fence) != nil {
		return zero, nil, invalidPostgresReplicationRollbackPublication()
	}
	guards, err = JoinPostgresCredentialReadConditions(verified.Conditions, guards)
	return cleanup, guards, err
}

func openPostgresReplicationRollbackSlot(
	ref AttemptRef,
	revision int64,
	verified PostgresReplicationVerifiedStandbyEvidence,
	prior workexecution.Input,
	actionRow, receiptRow *keyvalue.KeyValue,
) (change.PostgresReplicationSlotReceipt, error) {
	var zero change.PostgresReplicationSlotReceipt
	standby := verified.Standby
	action, err := decode[storedPostgresReplicationSlotAction](
		postgresReplicationSlotActionKind,
		actionRow,
		actionRow.Key,
		revision,
	)
	if err != nil || action.Attempt != ref || action.VerifyCandidateRevision != standby.VerifyCandidateRevision {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	grant := change.PostgresReplicationSlotGrant{
		Preflight: action.Preflight, Revision: actionRow.ModRevision, AdmittedAt: action.RecordedAt, Replay: true,
	}
	accepted, err := decode[storedPostgresReplicationSlotReceipt](
		postgresReplicationSlotReceiptKind,
		receiptRow,
		receiptRow.Key,
		revision,
	)
	slot, intent := accepted.Report, accepted.Report.Intent
	source, sourceErr := standby.Preparation.Source.Reference(prior.ID)
	if err != nil || sourceErr != nil || source.Runtime != prior || accepted.Attempt != ref ||
		accepted.VerifyCandidateRevision != standby.VerifyCandidateRevision ||
		intent.AttemptID != ref.AttemptID || intent.TaskID != ref.TaskID || intent.WorkItemID != ref.WorkID ||
		intent.Effect != verified.Receipt.Effect || intent.Source != source || intent.Slot != standby.Slot ||
		slot.Source != standby.SourceFloor || !validPostgresReplicationSlotReceipt(slot, grant, accepted.RecordedAt) {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	return slot, nil
}

func openPostgresReplicationRollbackSource(
	ref AttemptRef,
	revision int64,
	verified PostgresReplicationVerifiedStandbyEvidence,
	slot change.PostgresReplicationSlotReceipt,
	rows []*keyvalue.KeyValue,
	at time.Time,
) (change.PostgresRollbackReplicationCleanup, error) {
	var zero change.PostgresRollbackReplicationCleanup
	slotRow, seedRow, materialRow, installRow, receiptRow, createRow := rows[0], rows[1], rows[2], rows[3], rows[4], rows[5]
	standby := verified.Standby
	plan := standby.Preparation.Plan
	seed, err := decode[storedPostgresReplicationSeedReceipt](
		postgresReplicationSeedReceiptKind,
		seedRow,
		seedRow.Key,
		revision,
	)
	report, launch, placement := seed.Report, seed.Report.Launch, standby.Created.Placement
	if err != nil || seed.Attempt != ref || seed.VerifyCandidateRevision != standby.VerifyCandidateRevision ||
		standby.Preparation.Seed != evidence(seedRow.Value, launch.CandidateInput) ||
		report.Validate(ref.AttemptID, standby.Preparation.Source.Storage) != nil ||
		report.LaunchRevision >= seedRow.ModRevision || launch.SlotReceiptRevision != slotRow.ModRevision ||
		launch.SlotReceiptEvidence != evidence(
			slotRow.Value,
			plan,
		) || launch.CandidateInput != slot.Intent.Effect.CandidateInput ||
		launch.CandidateVolume != standby.CandidateVolume || launch.StageVolume != placement.StageVolume ||
		launch.StageStorage != placement.StageStorage || report.Data != placement.DataStorage || report.ManifestSHA256 != placement.ManifestSHA256 ||
		!freshPostgresReplicationStandbyObservation(
			report.ObservedAt,
			slot.ObservedAt,
			seed.RecordedAt,
		) || seed.RecordedAt.After(at) {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	materials, err := decode[storedPostgresReplicationProtectedMaterials](
		postgresReplicationProtectedMaterialsKind,
		materialRow,
		materialRow.Key,
		revision,
	)
	binding := materials.Binding
	if err != nil || binding.Attempt != ref || binding.Plan != plan ||
		binding.VerifyCandidateRevision != standby.VerifyCandidateRevision ||
		binding.SlotReceiptRevision != slotRow.ModRevision ||
		binding.SeedRevision != seedRow.ModRevision ||
		materials.RecordedAt.Before(seed.RecordedAt) ||
		materials.Materials.StandbyConfig != standby.Preparation.ProtectedAccess {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	materialProof := evidence(materialRow.Value, plan)
	install, err := decode[storedPostgresReplicationProtectedSourceInstall](
		postgresReplicationProtectedSourceInstallKind,
		installRow,
		installRow.Key,
		revision,
	)
	if err != nil || install.Attempt != ref || install.VerifyCandidateRevision != standby.VerifyCandidateRevision ||
		install.MaterialRevision != materialRow.ModRevision || install.Materials != materialProof ||
		install.RecordedAt.Before(materials.RecordedAt) || !install.RecordedAt.Before(install.ExpiresAt) {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	accepted, err := decode[storedPostgresReplicationProtectedSourceReceipt](
		postgresReplicationProtectedSourceReceiptKind,
		receiptRow,
		receiptRow.Key,
		revision,
	)
	grant := PreparedPostgresReplicationProtectedSourceInstall{
		Basis:     PostgresReplicationProtectedSetupBasis{SlotReceipt: slot},
		Materials: materials.Materials, MaterialEvidence: materialProof,
		ReplayRevision: installRow.ModRevision, RecordedAt: install.RecordedAt, ExpiresAt: install.ExpiresAt,
	}
	observed := accepted.Observation
	if err != nil || accepted.Attempt != ref || accepted.VerifyCandidateRevision != standby.VerifyCandidateRevision ||
		observed.Source != standby.Preparation.SourceIdentity ||
		!validPostgresReplicationProtectedSourceObservation(observed, grant, accepted.RecordedAt) {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	create, err := decode[storedPostgresReplicationStandbyCreate](
		postgresReplicationStandbyCreateKind,
		createRow,
		createRow.Key,
		revision,
	)
	if err != nil || create.Attempt != ref || create.VerifyCandidateRevision != standby.VerifyCandidateRevision ||
		create.Preflight.Placement != standby.Created.Placement || create.Preflight.MaterialRevision != materialRow.ModRevision ||
		create.Preflight.MaterialEvidence != materialProof || create.Preflight.SourceReceiptRevision != receiptRow.ModRevision ||
		create.Preflight.SourceReceiptEvidence != evidence(
			receiptRow.Value,
			plan,
		) || create.RecordedAt.Before(accepted.RecordedAt) ||
		create.RecordedAt.After(
			at,
		) || !standby.Created.CreatedAt.After(create.RecordedAt) || !standby.Created.CreatedAt.Before(create.ExpiresAt) {
		return zero, invalidPostgresReplicationRollbackPublication()
	}
	marker, err := change.PostgresReplicationSourceRoleMarker(
		ref.AttemptID,
		observed.AdmissionRevision,
		observed.SourceConfig,
	)
	if err != nil {
		return zero, err
	}
	return change.PostgresRollbackReplicationCleanup{
		Standby: standby, StandbyRevision: verified.Revision, SeedHelperID: launch.HelperContainerID,
		Install: change.PostgresReplicationProtectedSourceInstallGrant{
			Revision: installRow.ModRevision, MaterialRevision: materialRow.ModRevision, MaterialEvidence: materialProof,
			SourceConfig: observed.SourceConfig, AdmittedAt: install.RecordedAt, ExpiresAt: install.ExpiresAt, Replay: true,
		},
		SourceFiles: materials.Materials.SourceFiles, SourceInstalledAt: observed.InstalledAt,
		Slot: slot.Intent.Slot, RestartLSN: slot.RestartLSN,
		Role: observed.Role, RoleOID: observed.RoleOID, RoleMarker: marker, SystemID: observed.Source.SystemID,
	}, nil
}
