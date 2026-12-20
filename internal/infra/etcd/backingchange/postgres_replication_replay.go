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

const postgresReplicationReplayKind = "backing-change-postgres-replication-replay"

type PostgresReplicationReplayReport struct {
	CutoffRevision int64               `json:"cutoff_revision"`
	CutoffEvidence workexecution.Input `json:"cutoff_evidence"`
	Reference      workexecution.Input `json:"reference"`
	Proof          []byte              `json:"proof"`
	ObservedAt     time.Time           `json:"observed_at"`
}

type storedPostgresReplicationReplay struct {
	Attempt       AttemptRef                               `json:"attempt"`
	GrantRevision int64                                    `json:"grant_revision"`
	Report        PostgresReplicationReplayReport          `json:"report"`
	RecordedAt    time.Time                                `json:"recorded_at"`
	Recovery      *storedPostgresReplicationReplayRecovery `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationReplay struct {
	PreparedReceipt
	Evidence workexecution.Input
}

func postgresReplicationReplayKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-replay"
}

// PreparePostgresReplicationReplay advances VerifyFinalData only if the
// exact selected private standby replayed the accepted source cutoff.
func (repository *Repository) PreparePostgresReplicationReplay(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision, grantRevision int64,
	request *PostgresReplicationReplayReport,
	at time.Time,
) (PreparedPostgresReplicationReplay, error) {
	var zero PreparedPostgresReplicationReplay
	cutoff, err := repository.PreparePostgresReplicationCutoff(ctx, ref, revision, fenceRevision, nil, at)
	if err != nil {
		return zero, err
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	cutover := loaded.state.Cutover
	if len(cutover.Receipts) < 2 || cutoff.ReplayRevision <= fenceRevision || grantRevision <= cutoff.ReplayRevision {
		return zero, invalidPostgresReplicationWriterFence()
	}
	stage := change.Cutover{Plan: cutover.Plan, Receipts: cutover.Receipts[:2]}
	stage, err = stage.Begin(loaded.state.Plan)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationReplayKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	var saved storedPostgresReplicationReplay
	if row == nil {
		checkpoint := loaded.view.Checkpoint.Record
		if request == nil || checkpoint == nil || checkpoint.Sequence != 5 ||
			request.ObservedAt.Before(checkpoint.RecordedAt) {
			return zero, invalidPostgresReplicationWriterFence()
		}
		saved = storedPostgresReplicationReplay{
			Attempt:       ref,
			GrantRevision: grantRevision,
			Report:        *request,
			RecordedAt:    at,
		}
	} else {
		saved, err = decode[storedPostgresReplicationReplay](postgresReplicationReplayKind, row, key, revision)
		if err != nil || row.Version != 1 || saved.Attempt != ref || saved.GrantRevision != grantRevision ||
			request != nil && !samePostgresReplicationReplayReport(saved.Report, *request) {
			return zero, invalidPostgresReplicationWriterFence()
		}
	}
	if !validPostgresReplicationReplayReport(saved, cutoff, at) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	report := saved.Report
	if err := change.OpenPostgresReplicationReplay(
		loaded.state.Plan,
		stage,
		report.Reference,
		report.Proof,
		cutoff.Report.Cutoff,
	); err != nil {
		return zero, err
	}
	if saved.Recovery != nil &&
		(saved.Recovery.ExecutorRevision <= 0 || saved.Recovery.ExecutorRevision >= row.ModRevision ||
			!validBridgeRetirementActor(ref.Executor, saved.Recovery.Actor, saved.Recovery.Actor) ||
			report.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) ||
			saved.recoveredReport().Validate(loaded.state.Plan, stage, cutoff.Report.Cutoff, cutoff.ReplayRevision, cutoff.Report.Reference) != nil) {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	receipt := change.Receipt{Effect: *stage.Pending, Observed: stage.Pending.Target, Proof: report.Reference}
	prepared, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: grantRevision},
		at,
		change.VerifyFinalData,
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
		row != nil && (prepared.ReplayRevision != row.ModRevision || row.ModRevision <= grantRevision) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	limit := keyvalue.MaximumOperations
	if saved.Recovery != nil || cutoff.recoveryFence != nil {
		limit = keyvalue.MaximumDirectPostgresRestoreOperationsPerArm
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		limit,
		cutoff.Change.Conditions,
		prepared.Change.Conditions,
	)
	if err != nil {
		return zero, err
	}
	guards, err = postgresReplicationStandbyGuardsWithin(limit, guards, key, row)
	if err != nil || len(guards)+len(prepared.Change.Mutations)+1 > limit {
		return zero, invalidPostgresReplicationWriterFence()
	}
	if row == nil {
		raw, err := encode(postgresReplicationReplayKind, saved)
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
	return PreparedPostgresReplicationReplay{PreparedReceipt: prepared, Evidence: report.Reference}, nil
}

func validPostgresReplicationReplayReport(
	saved storedPostgresReplicationReplay,
	cutoff PreparedPostgresReplicationCutoff,
	at time.Time,
) bool {
	report := saved.Report
	return report.CutoffRevision == cutoff.ReplayRevision && report.CutoffEvidence == cutoff.Report.Reference &&
		len(report.Proof) > 0 && len(report.Proof) <= postgresReplicationCutoffMaxBytes &&
		backupruntime.ValidBackupRuntimeInstant(at) && backupruntime.ValidBackupRuntimeInstant(saved.RecordedAt) &&
		backupruntime.ValidBackupRuntimeInstant(report.ObservedAt) && !saved.RecordedAt.After(at) &&
		!report.ObservedAt.Before(cutoff.Report.ObservedAt) && !report.ObservedAt.After(saved.RecordedAt) &&
		saved.RecordedAt.Sub(report.ObservedAt) <= postgresReplicationWriterFencePreflightAge
}

func samePostgresReplicationReplayReport(left, right PostgresReplicationReplayReport) bool {
	return left.CutoffRevision == right.CutoffRevision && left.CutoffEvidence == right.CutoffEvidence &&
		left.Reference == right.Reference &&
		left.ObservedAt.Equal(right.ObservedAt) &&
		bytes.Equal(left.Proof, right.Proof)
}
