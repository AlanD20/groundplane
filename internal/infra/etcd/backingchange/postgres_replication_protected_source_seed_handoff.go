package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readProtectedSourceTLSRetiredRevision(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (int64, error) {
	rows, err := repository.readExact(ctx, revision, postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID))
	if err != nil {
		return 0, err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		return row.ModRevision, nil
	}
	return 0, nil
}

// readInterruptedPostgresReplicationSeedAfterTLS reopens the original Seed
// helper with the entire protected source chain held under exact guards.
// The selected phase determines which subsequent cleanup records may exist.
func (repository *Repository) readInterruptedPostgresReplicationSeedAfterTLS(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	interrupted PostgresReplicationInterruption,
	tlsRetiredRevision int64,
	at time.Time,
	phase postgresReplicationProtectedRecoveryPhase,
) (InterruptedPostgresReplicationSeed, error) {
	var zero InterruptedPostgresReplicationSeed
	revision := loaded.view.Work.ReadRevision
	source, err := repository.readHistoricalPostgresReplicationProtectedSource(ctx, ref, loaded, interrupted, at, phase)
	if err != nil {
		return zero, err
	}
	undo, err := repository.readProtectedSourceUndoFromSource(ctx, ref, revision, source, at)
	if err != nil {
		return zero, err
	}
	sql, err := repository.readProtectedSourceSQLFromUndo(ctx, ref, revision, undo, at)
	if err != nil {
		return zero, err
	}
	reload, err := repository.readProtectedSourceReloadFromSQL(ctx, ref, revision, sql, at)
	if err != nil {
		return zero, err
	}
	role, err := repository.readProtectedSourceRoleRetirementFromReload(ctx, ref, revision, reload, at)
	if err != nil {
		return zero, err
	}
	tls, err := repository.readProtectedSourceTLSRetirementFromRole(ctx, ref, revision, role, at)
	if err != nil {
		return zero, err
	}
	if tls.TLSRetiredRevision != tlsRetiredRevision || tls.TLSRetiredRevision <= tls.TLSRetirement.Revision ||
		tls.TLSRetiredEvidence.Validate() != nil || tls.TLSRetiredEvidence.ID != tls.Cutover.Plan.ID {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	seed := tls.InterruptedPostgresReplicationSeed
	seed.Conditions = tls.Conditions
	seed.ProtectedSourceTLSRetiredRevision = tls.TLSRetiredRevision
	seed.ProtectedSourceTLSRetiredEvidence = tls.TLSRetiredEvidence
	seed.protectedSourceTLSRetiredRecordedAt = tls.TLSRetiredRecordedAt
	return repository.bindInterruptedPostgresReplicationSeedObservations(ctx, ref, revision, seed, at)
}

func (repository *Repository) readPostgresReplicationSlotAfterProtectedSourceTLS(
	ctx context.Context, ref AttemptRef, loaded snapshot, interrupted PostgresReplicationInterruption, at time.Time,
	phase postgresReplicationProtectedRecoveryPhase,
) (InterruptedPostgresReplicationAdmittedSeedStage, bool, error) {
	var zero InterruptedPostgresReplicationAdmittedSeedStage
	revision := loaded.view.Work.ReadRevision
	tlsRetiredRevision, err := repository.readProtectedSourceTLSRetiredRevision(ctx, ref, revision)
	if err != nil || tlsRetiredRevision == 0 {
		return zero, false, err
	}
	seed, err := repository.readInterruptedPostgresReplicationSeedAfterTLS(
		ctx, ref, loaded, interrupted, tlsRetiredRevision, at, phase)
	if err != nil {
		return zero, true, err
	}
	stage, err := repository.readPostgresReplicationSlotAfterSeedRemoval(ctx, ref, revision, seed, at)
	return stage, true, err
}
