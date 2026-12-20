package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type PostgresReplicationSettlementRuntime struct {
	Runtime                    *agentpb.BackingInstanceRuntime
	Managed                    *change.ManagedEndpointAuthority
	Restart                    executionplan.PostgresReplicationReplacementRestarted
	RestartRev                 int64
	RestartGrant               executionplan.PostgresReplicationReplacementRestartGrant
	TaskCreatedAt              time.Time
	VerifyServingGrantRevision int64
	AccessProofRevision        int64
	Conditions                 []keyvalue.Condition
	originalRetirementRecovery *storedPostgresReplicationRetirementRecovery
	replacementRestartRecovery *storedPostgresReplicationRetirementRecovery
}

// ReadInterruptedPostgresReplicationSettlementRuntime is restricted to the
// authenticated receipt-only view. It reopens immutable effect results and
// the approved runtime, with no stage grant or Agent input delivery.
func (repository *Repository) ReadInterruptedPostgresReplicationSettlementRuntime(
	ctx context.Context,
	authority workqueue.ResumeView,
	replacement workexecution.Identity,
	proof workexecution.Input,
	at time.Time,
) (PostgresReplicationSettlementRuntime, error) {
	var zero PostgresReplicationSettlementRuntime
	if authority.CurrentExecutor || !authority.CanSettleResult() || proof.Validate() != nil {
		return zero, invalidPostgresReplicationPublication()
	}
	attempt, revision := authority.Attempt.Attempt, authority.Work.ReadRevision
	ref := AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
	interruption, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, replacement, at)
	if err != nil {
		return zero, err
	}
	if interruption.Phase != PostgresReplicationInterruptedPublication || interruption.ReceiptProof != proof ||
		!slices.Contains(
			interruption.Conditions,
			keyvalue.Condition{Key: workqueue.ExecutorKey(replacement), ModRevision: authority.ExecutorRevision},
		) {
		return zero, invalidPostgresReplicationPublication()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if err := validateBackingSettlementAuthority(authority, loaded.view); err != nil {
		return zero, err
	}
	if loaded.view.Work.Item.Item.ForwardRevoked {
		return zero, invalidPostgresReplicationPublication()
	}
	selected := interruption.settled
	runtime, runtimeGuards, err := repository.readPublishedPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	selected.Runtime = runtime
	if loaded.state.Plan.Mode == change.Managed {
		managed, _, guard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return zero, err
		}
		selected.Managed = &managed
		runtimeGuards = append(runtimeGuards, guard)
	}
	serving, servedAt, servingGuards, err := repository.readRecoveredPostgresRetirementVerifiedServing(
		ctx,
		ref,
		loaded,
		at,
	)
	if err != nil {
		return zero, err
	}
	basis := selected.RestartGrant.OriginalGrant.Basis
	if servedAt != basis.ServingRevision || serving != basis.Serving {
		return zero, invalidPostgresReplicationPublication()
	}
	selected.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, interruption.Conditions, runtimeGuards, servingGuards)
	if err != nil {
		return zero, err
	}
	return selected, nil
}

// ReadPostgresReplicationSettlementRuntime selects the approved runtime for
// publication only after its verified restart policy receipt has committed.
// The returned conditions must be included in the eventual write.
func (repository *Repository) ReadPostgresReplicationSettlementRuntime(
	ctx context.Context,
	authority workqueue.ResumeView,
	proof workexecution.Input,
	at time.Time,
) (PostgresReplicationSettlementRuntime, error) {
	var zero PostgresReplicationSettlementRuntime
	attempt, revision := authority.Attempt.Attempt, authority.Work.ReadRevision
	ref := AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if err := validateBackingSettlementAuthority(authority, loaded.view); err != nil {
		return zero, err
	}
	keys := []string{postgresReplicationOriginalRetirementKey(ref.WorkID),
		postgresReplicationOriginalRetiredKey(ref.WorkID), postgresReplicationReplacementRestartKey(ref.WorkID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.Version != 1 {
			return zero, invalidPostgresReplicationReplacementRestart()
		}
	}
	restart, err := repository.PreparePostgresReplicationReplacementRestarted(ctx, ref, revision, loaded.stateRevision,
		rows[0].ModRevision, rows[1].ModRevision, rows[2].ModRevision, nil, at)
	if err != nil {
		return zero, err
	}
	if restart.ReplayRevision <= rows[2].ModRevision || proof != restart.Evidence ||
		len(restart.Change.Mutations) != 0 {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	runtime, runtimeGuards, err := repository.readPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	witness, _, witnessGuards, err := readPostgresRestoreEvidence[storedPostgresReplicationServing](
		ctx,
		repository,
		ref,
		revision,
		loaded.state.Cutover.Receipts[5],
		postgresReplicationVerifiedServingKey(ref.WorkID),
		postgresReplicationVerifiedServingKind,
	)
	if err != nil {
		return zero, err
	}
	result := PostgresReplicationSettlementRuntime{
		Runtime:                    runtime,
		Restart:                    restart.Observation,
		RestartRev:                 restart.ReplayRevision,
		RestartGrant:               restart.Grant,
		TaskCreatedAt:              authority.Work.Task.Task.CreatedAt,
		VerifyServingGrantRevision: witness.Request.GrantRevision,
		AccessProofRevision:        witness.AccessProofRevision,
	}

	if loaded.state.Plan.Mode == change.Managed {
		authority, _, guard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return zero, err
		}
		result.Managed = &authority
		runtimeGuards = append(runtimeGuards, guard)
	}
	result.Conditions, err = JoinPostgresCredentialReadConditions(
		restart.Change.Conditions,
		runtimeGuards,
		witnessGuards,
	)
	return result, err
}
