package workdispatch

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type interruptedDirectPostgresOwner interface {
	PrepareInterruptedDirectPostgresDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeDirectPostgresInterruptedDelivery, error)
}

func (delivery *AgentDeliveries) sendInterruptedDirectPostgres(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization, readiness AgentReadiness,
) (bool, error) {
	if !readiness.BackingPostgresLogicalInterruption || !readiness.BackingPostgresOriginalRecovery {
		return false, nil
	}
	if view.Checkpoint.Record != nil &&
		(view.Checkpoint.Record.Sequence == 8 || view.Checkpoint.Record.Sequence == 9) &&
		!canSendLogicalPostgresRecovery(readiness) {
		return false, nil
	}
	owner, ok := delivery.backingChange.(interruptedDirectPostgresOwner)
	if !ok {
		return false, nil
	}
	readback, err := owner.PrepareInterruptedDirectPostgresDelivery(ctx, view, authorization)
	if err != nil || readback == nil {
		return false, err
	}
	defer executionplan.ClearInterruptedDirectPostgresDelivery(readback)
	return true, readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangeDirectPostgresInterruptedDelivery{
			BackingChangeDirectPostgresInterruptedDelivery: readback,
		},
	})
}
