package workdispatch

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func canSendMySQLRecovery(readiness AgentReadiness) bool {
	return readiness.CanSendMySQLRecovery == nil || readiness.CanSendMySQLRecovery()
}

func (delivery *AgentDeliveries) sendInterruptedMySQLReadback(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization, readiness AgentReadiness,
) (bool, error) {
	if !readiness.BackingMySQLDirect {
		return false, nil
	}
	send := readiness.SendInterruptedBackingRecovery
	if view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence == 3 {
		readback, err := delivery.backingChange.PrepareInterruptedMySQLFenceDelivery(ctx, view, authorization)
		if readback != nil {
			defer executionplan.ClearMySQLFenceReadbackDelivery(readback)
		}
		if err != nil {
			return false, err
		}
		if readback != nil {
			if !canSendMySQLRecovery(readiness) {
				return true, nil
			}
			return true, send(
				&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlFenceReadbackDelivery{
					BackingChangeMysqlFenceReadbackDelivery: readback,
				}},
			)
		}
	}
	if view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence == 7 {
		readback, err := delivery.backingChange.PrepareInterruptedMySQLStartDelivery(ctx, view, authorization)
		if readback != nil {
			defer executionplan.ClearMySQLStartReadbackDelivery(readback)
		}
		if err != nil {
			return false, err
		}
		if readback != nil {
			if !canSendMySQLRecovery(readiness) {
				return true, nil
			}
			return true, send(
				&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlStartReadbackDelivery{
					BackingChangeMysqlStartReadbackDelivery: readback,
				}},
			)
		}
	}
	if view.Checkpoint.Record != nil && (view.Checkpoint.Record.Sequence == 8 || view.Checkpoint.Record.Sequence == 9) {
		readback, err := delivery.backingChange.PrepareInterruptedMySQLEndpointDelivery(ctx, view, authorization)
		if readback != nil {
			defer executionplan.ClearMySQLEndpointReadbackDelivery(readback)
		}
		if err != nil {
			return false, err
		}
		if readback != nil {
			if !canSendMySQLRecovery(readiness) {
				return true, nil
			}
			return true, send(
				&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeMysqlEndpointReadbackDelivery{
						BackingChangeMysqlEndpointReadbackDelivery: readback,
					},
				},
			)
		}
	}
	if view.Checkpoint.Record != nil &&
		(view.Checkpoint.Record.Sequence == 10 || view.Checkpoint.Record.Sequence == 11) {
		readback, err := delivery.backingChange.PrepareInterruptedMySQLVerifyServingDelivery(ctx, view, authorization)
		if readback != nil {
			defer executionplan.ClearMySQLVerifyServingReadbackDelivery(readback)
		}
		if err != nil {
			return false, err
		}
		if readback != nil {
			if !canSendMySQLRecovery(readiness) {
				return true, nil
			}
			return true, send(
				&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeMysqlVerifyServingReadbackDelivery{
						BackingChangeMysqlVerifyServingReadbackDelivery: readback,
					},
				},
			)
		}
	}
	readback, err := delivery.backingChange.PrepareInterruptedMySQLServingDelivery(ctx, view, authorization)
	if readback != nil {
		defer executionplan.ClearMySQLServingReadbackDelivery(readback)
	}
	if err != nil || readback == nil {
		return false, err
	}
	if !canSendMySQLRecovery(readiness) {
		return true, nil
	}
	return true, send(
		&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlServingReadbackDelivery{
			BackingChangeMysqlServingReadbackDelivery: readback,
		}},
	)
}

// Retry only the explicit readback paths on unchanged heartbeats. Other
// Backing Change reconciliation belongs to the readiness transition.
func (delivery *AgentDeliveries) retryInterruptedMySQLReadbacks(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	readiness AgentReadiness,
) ([]Issue, error) {
	interrupted, err := delivery.queue.InterruptedReadyMySQLBackingChangeDeliveries(ctx, authorization.Identity())
	if err != nil {
		return nil, err
	}
	var issues []Issue
	for _, prior := range interrupted {
		if !canSendMySQLRecovery(readiness) {
			break
		}
		attempt := prior.Attempt.Attempt
		view, err := delivery.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
		if err == nil && view.ActiveAttempt && view.Attempt.Attempt.FinishedAt == nil &&
			view.Work.Task.Task.Action == workexecution.ActionRestore && view.Checkpoint.Record != nil {
			switch view.Checkpoint.Record.Sequence {
			case 3, 7, 8, 9, 10, 11, 12:
				_, err = delivery.sendInterruptedMySQLReadback(ctx, view, authorization, readiness)
			}
		}
		if err != nil {
			issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
		}
	}
	return issues, nil
}
