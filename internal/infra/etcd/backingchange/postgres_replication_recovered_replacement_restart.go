package backingchange

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

type InterruptedPostgresReplicationReplacementRestart struct {
	Retirement              InterruptedPostgresReplicationOriginalRetirement
	OriginalRetired         executionplan.PostgresReplicationOriginalRetired
	OriginalRetiredRevision int64
	OriginalRetiredProof    workexecution.Input
	Grant                   *executionplan.PostgresReplicationReplacementRestartGrant
	Conditions              []keyvalue.Condition
	guards                  []keyvalue.Condition
}

type recoveredPostgresRestartBasis struct {
	InterruptedPostgresReplicationReplacementRestart
	loaded snapshot
	draft  executionplan.PostgresReplicationReplacementRestartGrant
}

func (repository *Repository) ReadInterruptedPostgresReplicationReplacementRestart(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationReplacementRestart, error) {
	basis, err := repository.readRecoveredPostgresRestartBasis(ctx, ref, revision, actor, at, false)
	return basis.InterruptedPostgresReplicationReplacementRestart, err
}

func (repository *Repository) readRecoveredPostgresRestartBasis(ctx context.Context, ref AttemptRef, revision int64,
	actor workexecution.Identity, at time.Time, allowCommitted bool,
) (recoveredPostgresRestartBasis, error) {
	var zero recoveredPostgresRestartBasis
	basis, err := repository.readRecoveredPostgresRetirementBasis(ctx, ref, revision, actor, at, true)
	if err != nil {
		return zero, err
	}
	if basis.Grant == nil {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	workID := ref.WorkID
	retiredKey, restartedKey := postgresReplicationOriginalRetiredKey(
		workID,
	), postgresReplicationReplacementRestartedKey(
		workID,
	)
	rows, err := repository.readExact(
		ctx,
		revision,
		retiredKey,
		restartedKey,
		postgresReplicationPublicationKey(workID),
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	raw, err := decode[storedPostgresReplicationOriginalRetired](
		postgresReplicationOriginalRetiredKind,
		rows[0],
		retiredKey,
		revision,
	)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision <= basis.Grant.Revision || raw.Attempt != ref ||
		!validPostgresReplicationInterruptedReceiptTime(raw.RecordedAt, raw.Observation.ObservedAt, at) ||
		(!allowCommitted && rows[1] != nil) || rows[2] != nil {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	proof, err := raw.Observation.Reference(*basis.Grant)
	if err != nil {
		return zero, err
	}
	retired := PreparedPostgresReplicationOriginalRetired{
		Grant:           *basis.Grant,
		Observation:     raw.Observation,
		Evidence:        proof,
		PreparedReceipt: PreparedReceipt{ReplayRevision: rows[0].ModRevision},
	}
	retired.Change.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		basis.guards,
		[]keyvalue.Condition{{Key: retiredKey, ModRevision: retired.ReplayRevision},
			{
				Key:         restartedKey,
				ModRevision: rollbackOptionalRevision(rows[1]),
			}, {Key: postgresReplicationPublicationKey(workID)}},
	)
	if err != nil {
		return zero, err
	}
	state, err := repository.openRecoveredPostgresRestartGrant(ctx, ref, basis.loaded, retired, raw.RecordedAt, at)
	if err != nil {
		return zero, err
	}
	result := InterruptedPostgresReplicationReplacementRestart{
		Retirement:              basis.InterruptedPostgresReplicationOriginalRetirement,
		OriginalRetired:         raw.Observation,
		OriginalRetiredRevision: retired.ReplayRevision,
		OriginalRetiredProof:    proof,
		Conditions:              state.Change.Conditions,
		guards:                  slices.Clone(state.Change.Conditions),
	}
	if !state.Absent {
		result.Grant = &state.Grant
	}
	return recoveredPostgresRestartBasis{
		InterruptedPostgresReplicationReplacementRestart: result,
		loaded: basis.loaded,
		draft:  state.Grant,
	}, nil
}

func validHistoricalPostgresRestartWindow(saved storedPostgresReplicationReplacementRestart, ref AttemptRef,
	loaded snapshot, revision int64, at time.Time,
) bool {
	if saved.Recovery == nil {
		return validPostgresReplicationInterruptedWindow(saved.AdmittedAt, saved.ExpiresAt, loaded, at)
	}
	return saved.Recovery.valid(ref, loaded, revision) && recordcodec.IsCanonicalUTC(saved.AdmittedAt) &&
		recordcodec.IsCanonicalUTC(saved.ExpiresAt) && !saved.AdmittedAt.Before(loaded.view.Attempt.Attempt.Deadline) &&
		!saved.AdmittedAt.After(
			at,
		) && saved.ExpiresAt.Sub(saved.AdmittedAt) == executionplan.PostgresReplicationReplacementRestartWindow
}
