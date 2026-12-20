package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

type InterruptedPostgresOriginalPolicyDelivery struct {
	InterruptedPostgresOriginalRestartDelivery
	Running               PostgresOriginalRunningReport
	RunningRevision       int64
	RunningRecordedAt     time.Time
	RequiredPolicy        change.RestartPolicy
	IssuedPolicy          *InterruptedPostgresOriginalIssuedPolicy
	PolicyReceipt         *PostgresOriginalRecoveryPolicyReport
	PolicyReceiptRevision int64
}

type InterruptedPostgresOriginalIssuedPolicy struct {
	GrantedTo  workexecution.Identity
	Request    PostgresOriginalRecoveryPolicyRequest
	Policy     change.RestartPolicy
	Revision   int64
	RecordedAt time.Time
	ExpiresAt  time.Time
}

// ReadInterruptedPostgresOriginalRecoveryPolicy exposes the original accepted
// running observation and a committed policy action for inspection on reconnect.
func (repository *Repository) ReadInterruptedPostgresOriginalRecoveryPolicy(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
) (InterruptedPostgresOriginalPolicyDelivery, error) {
	var zero InterruptedPostgresOriginalPolicyDelivery
	restart, err := repository.ReadInterruptedPostgresOriginalRestart(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	owned := false
	defer func() {
		if !owned {
			clear(restart.OriginalArtifact)
			clearInterruptedPostgresServingInputs(restart.Inputs)
		}
	}()
	scope := restart.InterruptedPostgresOriginalRecoveryScope
	running, runningRev, guards, err := repository.readOriginalRecoveryRunning(ctx, ref, revision, scope)
	if err != nil {
		return zero, err
	}
	actionKey, receiptKey := postgresOriginalRecoveryPolicyKeys(ref)
	rows, err := repository.readExact(ctx, revision, actionKey, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	out := InterruptedPostgresOriginalPolicyDelivery{InterruptedPostgresOriginalRestartDelivery: restart,
		Running: running.Report, RunningRevision: runningRev, RunningRecordedAt: running.RecordedAt,
		RequiredPolicy: scope.Original.Target.RestartPolicy}
	policy := out.RequiredPolicy
	policyGuards := []keyvalue.Condition{{Key: actionKey}, {Key: receiptKey}}
	if row := rows[0]; row != nil {
		action, err := decode[storedPostgresOriginalRecoveryPolicy](
			postgresOriginalRecoveryPolicyGrantKind,
			row,
			actionKey,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= runningRev || action.Attempt != ref ||
			action.Executor.Validate() != nil || action.Executor.HostID != ref.Executor.HostID || action.Process == [16]byte{} ||
			action.Report.ActionRevision != 0 || action.Report.Policy != policy || postgresRestartOriginallyDisabled(scope.Original.Target) ||
			!recordcodec.IsCanonicalUTC(action.RecordedAt) ||
			!matchesOriginalRecoveryPolicyObservation(
				action.Report.PostgresOriginalRecoveryPolicyRequest,
				running,
				runningRev,
				action.RecordedAt,
			) {
			return zero, conflict("PostgreSQL original policy delivery differs from its committed serving authority")
		}
		out.IssuedPolicy = &InterruptedPostgresOriginalIssuedPolicy{GrantedTo: action.Executor,
			Request: action.Report.PostgresOriginalRecoveryPolicyRequest, Policy: policy, Revision: row.ModRevision,
			RecordedAt: action.RecordedAt, ExpiresAt: action.RecordedAt.Add(postgresRollbackPreflightAge)}
		policyGuards[0].ModRevision = row.ModRevision
	}
	if row := rows[1]; row != nil {
		receipt, err := decode[storedPostgresOriginalRecoveryPolicy](
			postgresOriginalRecoveryPolicyReceiptKind,
			row,
			receiptKey,
			revision,
		)
		if err != nil || row.Version != 1 || out.IssuedPolicy == nil || row.ModRevision <= out.IssuedPolicy.Revision ||
			receipt.Attempt != ref || receipt.Report.ActionRevision != out.IssuedPolicy.Revision || receipt.Report.Policy != policy ||
			receipt.Report.ObservedAt.Before(out.IssuedPolicy.RecordedAt) ||
			!matchesOriginalRecoveryPolicyObservation(
				receipt.Report.PostgresOriginalRecoveryPolicyRequest,
				running,
				runningRev,
				receipt.RecordedAt,
			) {
			return zero, conflict("PostgreSQL original policy delivery differs from its committed readback")
		}
		out.PolicyReceipt, out.PolicyReceiptRevision = &receipt.Report, row.ModRevision
		policyGuards[1].ModRevision = row.ModRevision
	}
	out.Conditions, err = JoinPostgresCredentialReadConditions(out.Conditions, guards, policyGuards)
	if err != nil {
		return zero, err
	}
	owned = true
	return out, nil
}
