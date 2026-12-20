package workdispatch

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (delivery *AgentDeliveries) sendInterruptedLogicalPostgres(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization, readiness AgentReadiness,
) (bool, error) {
	if !readiness.BackingPostgresLogicalInterruption || readiness.SendInterruptedBackingRecovery == nil {
		return false, nil
	}
	message, handled, err := delivery.backingChange.PrepareInterruptedLogicalCandidateDelivery(ctx, view, authorization,
		readiness.BackingPostgresManaged && readiness.BackingPostgresManagedPrivateCleanup)
	if err != nil || message == nil {
		return handled, err
	}
	defer executionplan.ClearInterruptedPostgresLogicalCandidateDelivery(
		message.GetBackingChangePostgresLogicalInterruptionDelivery(),
	)
	defer executionplan.ClearInterruptedPostgresCandidateCleanupDelivery(
		message.GetBackingChangePostgresInterruptedCandidateCleanupDelivery(),
	)
	if !canSendLogicalPostgresRecovery(readiness) {
		return true, nil
	}
	return true, readiness.SendInterruptedBackingRecovery(message)
}

func canSendLogicalPostgresRecovery(readiness AgentReadiness) bool {
	return readiness.CanSendLogicalPostgresRecovery == nil || readiness.CanSendLogicalPostgresRecovery()
}

func (delivery *AgentDeliveries) retryInterruptedReadbacks(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	readiness AgentReadiness,
	logicalPostgres, mySQL, postgresReplication bool,
) ([]Issue, error) {
	var issues []Issue
	if logicalPostgres && canSendLogicalPostgresRecovery(readiness) {
		interrupted, err := delivery.queue.InterruptedReadyLogicalPostgresDeliveries(ctx, authorization.Identity())
		if err != nil {
			return nil, err
		}
		for _, prior := range interrupted {
			if !canSendLogicalPostgresRecovery(readiness) {
				break
			}
			attempt := prior.Attempt.Attempt
			view, err := delivery.queue.ReadResume(
				ctx,
				attempt.TaskID,
				attempt.WorkItemID,
				attempt.ID,
				attempt.Executor,
			)
			if err == nil && view.ActiveAttempt && view.Attempt.Attempt.FinishedAt == nil {
				var handled bool
				handled, err = delivery.sendInterruptedLogicalPostgres(ctx, view, authorization, readiness)
				if !handled && err == nil {
					handled, err = delivery.sendInterruptedDirectPostgres(ctx, view, authorization, readiness)
				}
				if !handled && err == nil && view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence == 7 {
					err = delivery.retryInterruptedManagedMissingPostgresStart(ctx, view, authorization, readiness)
				}
			}
			if err != nil {
				issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
			}
		}
	}
	if mySQL && canSendMySQLRecovery(readiness) {
		retries, err := delivery.retryInterruptedMySQLReadbacks(ctx, authorization, readiness)
		issues = append(issues, retries...)
		if err != nil {
			return issues, err
		}
	}
	if postgresReplication && canSendPostgresReplicationRecovery(readiness) {
		retries, err := delivery.retryInterruptedPostgresReplication(ctx, authorization, readiness)
		return append(issues, retries...), err
	}
	return issues, nil
}
