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
// cleanup of a replication role or slot.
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
	if rows[1].ModRevision >= standby.Preparation.SeedReceiptRevision ||
		rows[2].ModRevision <= standby.Preparation.SeedReceiptRevision || rows[5].ModRevision != standby.Created.GrantRevision {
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
	source, err := openPostgresReplicationRollbackRole(ref, revision, standby, slot, rows[1:], at)
	if err != nil {
		return zero, nil, err
	}
	marker, err := change.PostgresReplicationSourceRoleMarker(
		ref.AttemptID,
		source.AdmissionRevision,
		source.SourceConfig,
	)
	if err != nil {
		return zero, nil, err
	}
	cleanup := change.PostgresRollbackReplicationCleanup{
		Standby: standby, StandbyRevision: verified.Revision, InstallRevision: source.AdmissionRevision,
		SourceConfig: source.SourceConfig, Slot: slot.Intent.Slot, RestartLSN: slot.RestartLSN,
		Role: source.Role, RoleOID: source.RoleOID, RoleMarker: marker, SystemID: source.Source.SystemID,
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

func openPostgresReplicationRollbackRole(
	ref AttemptRef,
	revision int64,
	standby change.PostgresReplicationVerifiedStandby,
	slot change.PostgresReplicationSlotReceipt,
	rows []*keyvalue.KeyValue,
	at time.Time,
) (change.PostgresReplicationProtectedSourceObservation, error) {
	var zero change.PostgresReplicationProtectedSourceObservation
	slotRow, materialRow, installRow, receiptRow, createRow := rows[0], rows[1], rows[2], rows[3], rows[4]
	plan := standby.Preparation.Plan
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
		binding.SeedRevision != standby.Preparation.SeedReceiptRevision ||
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
	return observed, nil
}
