package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// ReadPostgresReplicationVerifiedStandby reopens immutable VerifyCandidate
// evidence at the caller's fixed revision after the VerifyCandidate grant is
// no longer pending. The caller must fence its own authority before any effect.
func (repository *Repository) ReadPostgresReplicationVerifiedStandby(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	at time.Time,
) (PostgresReplicationVerifiedStandbyEvidence, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PostgresReplicationVerifiedStandbyEvidence{}, err
	}
	return repository.readPostgresReplicationVerifiedStandby(ctx, ref, loaded, at)
}

func (repository *Repository) readPostgresReplicationVerifiedStandby(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	at time.Time,
) (PostgresReplicationVerifiedStandbyEvidence, error) {
	var zero PostgresReplicationVerifiedStandbyEvidence
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if plan.Operation != change.ChangeRuntime || len(cutover.Receipts) == 0 ||
		!backupruntime.ValidBackupRuntimeInstant(at) {
		return zero, invalidPostgresReplicationSlot()
	}
	receipt := cutover.Receipts[0]
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	keys := []string{postgresReplicationVerifiedStandbyKey(workID), ReceiptKey(workID, 1), GrantKey(workID, 1),
		postgresReplicationStandbyObservationKey(
			workID,
		), postgresReplicationStandbyLaunchKey(workID), postgresReplicationStandbyCreatedKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	conditions := make([]keyvalue.Condition, len(keys))
	for index, row := range rows {
		if row == nil || row.Version != 1 || row.Key != keys[index] {
			return zero, invalidPostgresReplicationSlot()
		}
		conditions[index] = keyvalue.Condition{Key: keys[index], ModRevision: row.ModRevision}
	}
	saved, err := decode[storedPostgresReplicationVerifiedStandby](
		postgresReplicationVerifiedStandbyKind,
		rows[0],
		keys[0],
		revision,
	)
	if err != nil || saved.Attempt != ref || rows[0].ModRevision != rows[1].ModRevision ||
		rows[0].ModRevision > loaded.stateRevision ||
		!backupruntime.ValidBackupRuntimeInstant(saved.RecordedAt) ||
		saved.RecordedAt.After(at) {
		return zero, invalidPostgresReplicationSlot()
	}
	standby := saved.Standby
	generation, err := validatePostgresReplicationVerifiedStandby(plan, ref, standby)
	if err != nil || receipt.Observed != generation || receipt.Proof != standby.ObservationEvidence ||
		standby.VerifyCandidateRevision != rows[2].ModRevision || rows[2].ModRevision >= rows[0].ModRevision {
		return zero, invalidPostgresReplicationSlot()
	}
	native, err := decode[storedReceipt](receiptKind, rows[1], keys[1], revision)
	if err != nil ||
		native != (storedReceipt{Attempt: ref, Report: Report{GrantRevision: standby.VerifyCandidateRevision, Receipt: receipt}}) {
		return zero, invalidPostgresReplicationSlot()
	}
	grant, err := decode[storedGrant](grantKind, rows[2], keys[2], revision)
	if err != nil || grant != (storedGrant{Attempt: ref, Effect: receipt.Effect}) {
		return zero, invalidPostgresReplicationSlot()
	}
	observed, err := openPostgresReplicationStandbyVerificationHistory(ref, standby, saved, rows, revision)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards(ref), conditions)
	if err != nil {
		return zero, err
	}
	return PostgresReplicationVerifiedStandbyEvidence{Standby: standby, Receipt: receipt, Revision: rows[0].ModRevision,
		ObservationRevision: rows[3].ModRevision, ObservationAt: observed.RecordedAt, Conditions: guards}, nil
}

func openPostgresReplicationStandbyVerificationHistory(
	ref AttemptRef,
	standby change.PostgresReplicationVerifiedStandby,
	saved storedPostgresReplicationVerifiedStandby,
	rows []*keyvalue.KeyValue,
	revision int64,
) (storedPostgresReplicationStandbyObservation, error) {
	var zero storedPostgresReplicationStandbyObservation
	checkpointRow, observedRow, launchRow, createdRow := rows[0], rows[3], rows[4], rows[5]
	observedRevision := saved.ObservationRevision
	if observedRevision == 0 {
		observedRevision = checkpointRow.ModRevision
	} else if observedRevision >= checkpointRow.ModRevision {
		return zero, invalidPostgresReplicationSlot()
	}
	if observedRow.ModRevision != observedRevision || launchRow.ModRevision != standby.Observation.LaunchRevision ||
		createdRow.ModRevision != standby.CreatedRevision || launchRow.ModRevision >= observedRevision ||
		standby.ObservationEvidence != evidence(observedRow.Value, standby.Preparation.Plan) ||
		standby.CreatedEvidence != evidence(createdRow.Value, standby.Preparation.Plan) {
		return zero, invalidPostgresReplicationSlot()
	}
	observed, err := decode[storedPostgresReplicationStandbyObservation](
		postgresReplicationStandbyObservationKind,
		observedRow,
		observedRow.Key,
		revision,
	)
	if err != nil || observed.Attempt != ref || observed.VerifyCandidateRevision != standby.VerifyCandidateRevision ||
		observed.Observation != standby.Observation || observed.RecordedAt.After(saved.RecordedAt) ||
		saved.ObservationRevision == 0 && !observed.RecordedAt.Equal(saved.RecordedAt) {
		return zero, invalidPostgresReplicationSlot()
	}
	launch, err := decode[storedPostgresReplicationStandbyLaunch](
		postgresReplicationStandbyLaunchKind,
		launchRow,
		launchRow.Key,
		revision,
	)
	prepared, placement := standby.Preparation, standby.Created.Placement
	if err != nil || launch.Attempt != ref || launch.VerifyCandidateRevision != standby.VerifyCandidateRevision ||
		launch.Launch.ContainerID != standby.Created.ContainerID || launch.Launch.ImageID != placement.ImageID ||
		launch.Launch.NetworkID != placement.NetworkID || launch.Launch.Address != placement.Address ||
		launch.Launch.ManifestSHA256 != placement.ManifestSHA256 || launch.Launch.SeedReceiptRevision != prepared.SeedReceiptRevision ||
		launch.Launch.ProtectedAccessRevision != standby.CreatedRevision ||
		!validPostgresReplicationStandbyObservation(
			observed.Observation,
			PreparedPostgresReplicationStandbyLaunch{Launch: launch.Launch,
				RecordedAt: launch.RecordedAt, ReplayRevision: launchRow.ModRevision, SourceEndpoint: prepared.SourceEndpointID,
				SourceFloor: standby.SourceFloor},
			observed.RecordedAt,
		) {
		return zero, invalidPostgresReplicationSlot()
	}
	created, err := decode[storedPostgresReplicationStandbyCreated](
		postgresReplicationStandbyCreatedKind,
		createdRow,
		createdRow.Key,
		revision,
	)
	if err != nil || created.Attempt != ref || created.VerifyCandidateRevision != standby.VerifyCandidateRevision ||
		created.Observation != standby.Created || !freshPostgresReplicationStandbyObservation(launch.Launch.ObservedAt, created.RecordedAt, launch.RecordedAt) {
		return zero, invalidPostgresReplicationSlot()
	}
	return observed, nil
}
