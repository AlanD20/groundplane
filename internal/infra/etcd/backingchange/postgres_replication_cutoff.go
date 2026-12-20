package backingchange

import (
	"bytes"
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

const postgresReplicationCutoffKind = "backing-change-postgres-replication-cutoff"
const postgresReplicationCutoffMaxBytes = 8 * 1024

type PostgresReplicationCutoffReport struct {
	DrainRevision int64               `json:"drain_revision"`
	DrainEvidence workexecution.Input `json:"drain_evidence"`
	Reference     workexecution.Input `json:"reference"`
	Cutoff        []byte              `json:"cutoff"`
	ObservedAt    time.Time           `json:"observed_at"`
}

type storedPostgresReplicationCutoff struct {
	Attempt       AttemptRef                                `json:"attempt"`
	FenceRevision int64                                     `json:"fence_revision"`
	Report        PostgresReplicationCutoffReport           `json:"report"`
	RecordedAt    time.Time                                 `json:"recorded_at"`
	Recovery      *storedPostgresReplicationRecoveredCutoff `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationCutoff struct {
	PreparedReceipt
	Receipt       change.Receipt
	Report        PostgresReplicationCutoffReport
	recordedAt    time.Time
	forwardDrain  PreparedPostgresReplicationWriterDrainObservation
	recoveryFence *InterruptedPostgresReplicationWriterFence
}

func postgresReplicationCutoffKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-cutoff"
}

// PreparePostgresReplicationCutoff records the typed WAL evidence and its
// native FenceOriginal receipt atomically. A nil report only opens the
// previously committed exact cutoff for replay.
func (repository *Repository) PreparePostgresReplicationCutoff(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision int64,
	request *PostgresReplicationCutoffReport,
	at time.Time,
) (PreparedPostgresReplicationCutoff, error) {
	var zero PreparedPostgresReplicationCutoff
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationCutoffKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	saved, err := openPostgresReplicationCutoff(ref, revision, fenceRevision, row, request, at)
	if err != nil {
		return zero, err
	}
	if saved.Recovery != nil {
		return repository.openRecoveredPostgresReplicationCutoff(ctx, ref, loaded, row, saved, at)
	}
	drain, err := repository.ReadPostgresReplicationWriterDrainObservation(ctx, ref, revision, fenceRevision, at)
	if err != nil {
		return zero, err
	}
	if !validPostgresReplicationCutoffReport(saved, drain) || saved.RecordedAt.After(at) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	report := saved.Report
	fence := drain.Isolation
	effect := fence.Observation.Intent.Effect
	if _, err := change.OpenPostgresReplicationCutoff(loaded.state.Plan, effect, fence.Evidence,
		report.Reference, report.Cutoff, fence.Standby.SourceFloor); err != nil {
		return zero, err
	}
	receipt := change.Receipt{
		Effect:      effect,
		Observed:    effect.Target,
		Proof:       fence.Evidence,
		FinalCommit: report.Reference,
	}
	prepared, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: fenceRevision},
		at,
		change.FenceOriginal,
	)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
		}
	}()
	if row == nil && prepared.ReplayRevision != 0 ||
		row != nil && (prepared.ReplayRevision != row.ModRevision || row.ModRevision <= drain.ReplayRevision) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	guards, err := JoinPostgresCredentialReadConditions(drain.Change.Conditions, prepared.Change.Conditions)
	if err != nil {
		return zero, err
	}
	guards, err = postgresReplicationStandbyGuards(guards, key, row)
	if err != nil || len(guards)+len(prepared.Change.Mutations)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationWriterFence()
	}
	if row == nil {
		raw, err := encode(postgresReplicationCutoffKind, saved)
		if err != nil {
			return zero, err
		}
		prepared.Change.Mutations = append(
			prepared.Change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw},
		)
	}
	prepared.Change.Conditions = guards
	keep = true
	return PreparedPostgresReplicationCutoff{PreparedReceipt: prepared, Receipt: receipt, Report: report,
		recordedAt: saved.RecordedAt, forwardDrain: drain}, nil
}

func openPostgresReplicationCutoff(ref AttemptRef, revision, fenceRevision int64, row *keyvalue.KeyValue,
	request *PostgresReplicationCutoffReport, at time.Time,
) (storedPostgresReplicationCutoff, error) {
	var zero storedPostgresReplicationCutoff
	if row == nil {
		if request == nil || len(request.Cutoff) == 0 || len(request.Cutoff) > postgresReplicationCutoffMaxBytes {
			return zero, invalidPostgresReplicationWriterFence()
		}
		saved := storedPostgresReplicationCutoff{
			Attempt:       ref,
			FenceRevision: fenceRevision,
			Report:        *request,
			RecordedAt:    at,
		}
		saved.Report.Cutoff = bytes.Clone(request.Cutoff)
		return saved, nil
	}
	key := postgresReplicationCutoffKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationCutoff](postgresReplicationCutoffKind, row, key, revision)
	if err != nil || row.Version != 1 || saved.Attempt != ref || saved.FenceRevision != fenceRevision ||
		request != nil && !samePostgresReplicationCutoffReport(saved.Report, *request) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	return saved, nil
}

func validPostgresReplicationCutoffReport(
	saved storedPostgresReplicationCutoff,
	drain PreparedPostgresReplicationWriterDrainObservation,
) bool {
	report := saved.Report
	return drain.ReplayRevision > 0 && report.DrainRevision == drain.ReplayRevision &&
		report.DrainEvidence == drain.Evidence &&
		len(report.Cutoff) > 0 &&
		len(report.Cutoff) <= postgresReplicationCutoffMaxBytes &&
		backupruntime.ValidBackupRuntimeInstant(saved.RecordedAt) &&
		backupruntime.ValidBackupRuntimeInstant(report.ObservedAt) &&
		!report.ObservedAt.Before(drain.RecordedAt) &&
		!report.ObservedAt.After(saved.RecordedAt) &&
		saved.RecordedAt.Sub(report.ObservedAt) <= postgresReplicationWriterFencePreflightAge
}

func samePostgresReplicationCutoffReport(left, right PostgresReplicationCutoffReport) bool {
	return left.DrainRevision == right.DrainRevision && left.DrainEvidence == right.DrainEvidence &&
		left.Reference == right.Reference && left.ObservedAt.Equal(right.ObservedAt) && bytes.Equal(left.Cutoff, right.Cutoff)
}
