package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type PostgresReplicationInterruptionPhase string

const (
	PostgresReplicationInterruptedBeforeGrant     PostgresReplicationInterruptionPhase = "before_grant"
	PostgresReplicationInterruptedVerifyCandidate PostgresReplicationInterruptionPhase = "verify_candidate"
	PostgresReplicationInterruptedFenceOriginal   PostgresReplicationInterruptionPhase = "fence_original"
	PostgresReplicationInterruptedVerifyFinalData PostgresReplicationInterruptionPhase = "verify_final_data"
	PostgresReplicationInterruptedEnableCandidate PostgresReplicationInterruptionPhase = "enable_candidate"
	PostgresReplicationInterruptedSwitchEndpoint  PostgresReplicationInterruptionPhase = "switch_endpoint"
	PostgresReplicationInterruptedVerifyServing   PostgresReplicationInterruptionPhase = "verify_serving"
	PostgresReplicationInterruptedRetireOriginal  PostgresReplicationInterruptionPhase = "retire_original"
	PostgresReplicationInterruptedRestartPolicy   PostgresReplicationInterruptionPhase = "restore_restart_policy"
	PostgresReplicationInterruptedPublication     PostgresReplicationInterruptionPhase = "restart_receipt_pending_publication"
)

type PostgresReplicationInterruption struct {
	Forward                        workexecution.Attempt
	Replacement                    workexecution.Identity
	Plan                           change.Plan
	Phase                          PostgresReplicationInterruptionPhase
	CheckpointRevision             int64
	GrantRevision, ReceiptRevision int64
	ReceiptProof                   workexecution.Input
	Conditions                     []keyvalue.Condition
	settled                        PostgresReplicationSettlementRuntime
}

// ReadPostgresReplicationInterruption identifies the last durable boundary for
// the active replaced attempt. These observations grant no effects or
// settlement. A committed grant requires its own physical readback route.
func (repository *Repository) ReadPostgresReplicationInterruption(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (PostgresReplicationInterruption, error) {
	var zero PostgresReplicationInterruption
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || !recordcodec.IsCanonicalUTC(at) ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation {
		return zero, invalidPostgresReplicationInterruption()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, state := loaded.view, loaded.state
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	if view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		state.Plan.Operation != change.ChangeRuntime || item.Phase != workexecution.Running && item.Phase != workexecution.Assigned ||
		attempt.FinishedAt != nil || at.Before(attempt.AssignedAt) || attempt.StartedAt != nil && at.Before(*attempt.StartedAt) ||
		view.Checkpoint.Record != nil && at.Before(view.Checkpoint.Record.RecordedAt) {
		return zero, invalidPostgresReplicationInterruption()
	}
	result := PostgresReplicationInterruption{Forward: attempt, Replacement: replacement,
		Plan: state.Plan, CheckpointRevision: view.Checkpoint.Revision}
	executor := workqueue.ExecutorKey(replacement)
	rows, err := repository.readExact(ctx, revision, executor)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if _, err := openPostgresCleanupExecutor(rows[0], executor, view.ExecutorRevision, replacement); err != nil {
		return zero, err
	}
	guards := append(loaded.guards(ref), keyvalue.Condition{Key: executor, ModRevision: view.ExecutorRevision})
	publication := state.LockRevision
	if publication == 0 {
		publication = loaded.stateRevision
	}
	approval := PostgresReplicationAssignmentSnapshot{PublicationRevision: publication}
	reviews, err := repository.readPostgresReplicationAssignmentReview(ctx, ref, revision, loaded, &approval)
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	phase, err := repository.readPostgresReplicationInterruptedPhase(ctx, ref, loaded, at, &result)
	if err != nil {
		return zero, err
	}
	guards, err = JoinPostgresCredentialReadConditions(guards, reviews, claims, phase)
	if err != nil {
		return zero, err
	}
	result.Conditions, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	return result, nil
}

func (repository *Repository) readPostgresReplicationInterruptedPhase(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	at time.Time,
	result *PostgresReplicationInterruption,
) ([]keyvalue.Condition, error) {
	cutover := loaded.state.Cutover
	count := len(cutover.Receipts)
	phases := [...]PostgresReplicationInterruptionPhase{
		PostgresReplicationInterruptedVerifyCandidate, PostgresReplicationInterruptedFenceOriginal,
		PostgresReplicationInterruptedVerifyFinalData, PostgresReplicationInterruptedEnableCandidate,
		PostgresReplicationInterruptedSwitchEndpoint, PostgresReplicationInterruptedVerifyServing,
	}
	if count == len(phases) && cutover.Pending == nil {
		return repository.readPostgresReplicationInterruptedSettlement(ctx, ref, loaded, at, result)
	}
	if count >= len(phases) {
		return nil, invalidPostgresReplicationInterruption()
	}
	next := GrantKey(ref.WorkID, uint64(count+1))
	conditions := []keyvalue.Condition{{Key: next}}
	result.Phase = phases[count]
	switch {
	case cutover.Pending != nil:
		result.GrantRevision = loaded.stateRevision
		conditions[0].ModRevision = result.GrantRevision
	case count > 0:
		result.ReceiptRevision = loaded.stateRevision
		conditions = append(
			conditions,
			keyvalue.Condition{Key: ReceiptKey(ref.WorkID, uint64(count)), ModRevision: result.ReceiptRevision},
		)
	default:
		result.Phase = PostgresReplicationInterruptedBeforeGrant
	}
	keys := make([]string, len(conditions))
	for index, condition := range conditions {
		keys[index] = condition.Key
	}
	rows, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	for index, condition := range conditions {
		if !keyvalue.ConditionMatchesRead(condition, rows[index]) {
			return nil, invalidPostgresReplicationInterruption()
		}
	}
	return conditions, nil
}

func invalidPostgresReplicationInterruption() error {
	return conflict(
		"PostgreSQL runtime change interruption requires its exact active replaced attempt and durable effect boundary",
	)
}
