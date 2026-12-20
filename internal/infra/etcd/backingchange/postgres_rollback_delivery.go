package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// PostgresRollbackAssignmentInputs is the non-secret projection of the native
// rollback ledger. Materialized Compose, original Blueprint bytes and Secret
// values remain with their current Controllers and execution owners.
type PostgresRollbackAssignmentInputs struct {
	Attempt                  workexecution.Attempt
	ReadRevision             int64
	StateRevision            int64
	CheckpointRevision       int64
	ForwardPlan              change.Plan
	ForwardProgress          change.Cutover
	Plan                     change.RollbackPlan
	Progress                 change.RollbackCutover
	OriginalRuntime          change.DirectPredecessor
	OriginalReplication      *change.PostgresReplicationRuntimePin
	OriginalReplicationFence *change.PostgresReplicationWriterFenceObservation
	OriginalFence            PostgresFencePresent
	Serving                  executionplan.PostgresServingObservation
	Stages                   PostgresRollbackAssignmentStages

	OriginalReplicationCleanup *change.PostgresRollbackReplicationCleanup
}

// PostgresRollbackAssignmentStages identifies previously committed evidence
// for this attempt. A recorded grant is inspection authority on redelivery.
type PostgresRollbackAssignmentStages struct {
	FenceGrantRevision           int64
	DisableRestartRevision       int64
	ShutdownRevision             int64
	FenceRevision                int64
	FenceRecordedAt              time.Time
	VerifyRevision               int64
	EnableRevision               int64
	EnableRecordedAt             time.Time
	StartedRevision              int64
	StartedRecordedAt            time.Time
	ServingRevision              int64
	ServingRecordedAt            time.Time
	RestartPolicyActionRevision  int64
	RestartPolicyReceiptRevision int64
	Preflight                    *PostgresRollbackPreflight
	Fence                        *PostgresRollbackFenceReceiptRequest
	VerifiedOriginal             *PostgresRollbackOriginalRequest
	EnableOriginal               *PostgresRollbackEnableOriginalRequest
	Started                      *PostgresRollbackOriginalStartedRequest
	Serving                      *PostgresRollbackOriginalServingRequest
}

// ReadDirectPostgresRollbackAssignment reopens the exact current assignment at
// the supplied MVCC revision. It works before Start and for the same running
// attempt without publishing effects, credentials or new grants.
func (repository *Repository) ReadDirectPostgresRollbackAssignment(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (
	PostgresRollbackAssignmentInputs, error,
) {
	var zero PostgresRollbackAssignmentInputs
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	attempt := view.Attempt.Attempt
	if workexecution.ValidateDelivery(view.Work.Item.Item, attempt) != nil {
		return zero, conflict("PostgreSQL rollback delivery differs from its active execution phase")
	}
	if attempt.StartedAt != nil {
		if _, err := repository.work.ReadRunningClaimGuards(ctx, view); err != nil {
			return zero, err
		}
	}
	stages, err := repository.readPostgresRollbackAssignmentStages(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	restart, err := repository.readPostgresRollbackRestartAuthority(ctx, loaded, ref)
	if err != nil {
		return zero, err
	}
	stages.RestartPolicyActionRevision = restart.actionRevision
	stages.RestartPolicyReceiptRevision = restart.receiptRevision
	return PostgresRollbackAssignmentInputs{
		Attempt: attempt, ReadRevision: view.Work.ReadRevision, StateRevision: loaded.stateRevision,
		CheckpointRevision: view.Checkpoint.Revision, Plan: loaded.state.Plan, Progress: loaded.state.Progress,
		ForwardPlan: loaded.source.Forward, ForwardProgress: loaded.source.Cutover, OriginalRuntime: loaded.source.OriginalRuntime,
		OriginalReplication:        loaded.source.OriginalReplication,
		OriginalReplicationFence:   loaded.source.OriginalReplicationFence,
		OriginalReplicationCleanup: loaded.source.replicationCleanup,
		OriginalFence:              loaded.source.OriginalFence, Serving: loaded.source.Serving, Stages: stages,
	}, nil
}

func (repository *Repository) readPostgresRollbackAssignmentStages(ctx context.Context, ref AttemptRef,
	loaded postgresRollbackSnapshot,
) (PostgresRollbackAssignmentStages, error) {
	var zero PostgresRollbackAssignmentStages
	attempt := loaded.view.Attempt.Attempt
	if loaded.grant == nil {
		// Action records never precede their grant. Reject stray admissions
		// instead of delivering an apparently unstarted fence to a new worker.
		values, err := repository.readExact(ctx, loaded.view.Work.ReadRevision,
			postgresRollbackFenceActionKey(ref.WorkID, PostgresFenceDisableRestart),
			postgresRollbackFenceActionKey(ref.WorkID, PostgresFenceRequestShutdown))
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearValues(values)
		if values[0] != nil || values[1] != nil {
			return zero, conflict("PostgreSQL rollback delivery found actions without their fence grant")
		}
		return zero, nil
	}
	grant := loaded.grant
	if attempt.StartedAt == nil || !grant.RecordedAt.Before(attempt.Deadline) ||
		validatePostgresRollbackPreflight(loaded.source, grant.Preflight, *attempt.StartedAt, grant.RecordedAt) != nil {
		return zero, conflict("PostgreSQL rollback delivery has no exact started fence preflight")
	}
	actions, err := repository.readPostgresRollbackFenceActions(ctx, ref, loaded.view.Work.ReadRevision, loaded)
	if err != nil {
		return zero, err
	}
	result := PostgresRollbackAssignmentStages{
		FenceGrantRevision: loaded.grantRevision, DisableRestartRevision: actions.DisabledRevision,
		ShutdownRevision: actions.ShutdownRevision, FenceRevision: loaded.fenceRevision,
		VerifyRevision: loaded.originalRevision, EnableRevision: loaded.enableRevision,
		Preflight: &grant.Preflight,
	}
	if receipt := loaded.receipt; receipt != nil {
		if actions.DisabledRevision != receipt.DisabledRevision ||
			actions.ShutdownRevision != receipt.ShutdownRevision ||
			validatePostgresRollbackFenceReceipt(
				receipt.Request,
				*grant,
				actions,
				receipt.RecordedAt,
				attempt.Deadline,
			) != nil {
			return zero, conflict("PostgreSQL rollback delivery has no exact committed fence actions")
		}
		result.Fence = &receipt.Request
		result.FenceRecordedAt = receipt.RecordedAt
	}
	if loaded.original != nil {
		result.VerifiedOriginal = &loaded.original.Request
	}
	if loaded.enable != nil {
		result.EnableOriginal = &loaded.enable.Request
		result.EnableRecordedAt = loaded.enable.RecordedAt
	}
	if loaded.enabled != nil {
		result.Started = &loaded.enabled.Request
		result.StartedRevision = loaded.enabledRevision
		result.StartedRecordedAt = loaded.enabled.RecordedAt
	}
	if loaded.serving != nil {
		result.Serving = &loaded.serving.Request
		result.ServingRevision = loaded.servingRevision
		result.ServingRecordedAt = loaded.serving.RecordedAt
	}
	return result, nil
}
