package workdispatch

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type interruptedManagedMissingPostgresOwner interface {
	PrepareInterruptedManagedMissingPostgresStartDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (
		*agentpb.BackingChangeManagedPostgresStartInterruptedDelivery,
		*agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery,
		error,
	)
}

func (delivery *AgentDeliveries) retryInterruptedManagedMissingPostgresStart(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
	readiness AgentReadiness,
) error {
	if !readiness.BackingPostgresManaged || !canSendLogicalPostgresRecovery(readiness) {
		return nil
	}
	owner, ok := delivery.backingChange.(interruptedManagedMissingPostgresOwner)
	if !ok {
		return nil
	}
	start, dormant, err := owner.PrepareInterruptedManagedMissingPostgresStartDelivery(ctx, view, authorization)
	if err != nil {
		return err
	}
	if start != nil {
		defer executionplan.ClearInterruptedManagedPostgresStartDelivery(start)
		return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresStartInterruptedDelivery{
				BackingChangeManagedPostgresStartInterruptedDelivery: start},
		})
	}
	if dormant != nil {
		defer executionplan.ClearInterruptedAdoptedPostgresCleanupDelivery(dormant)
		return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedAdoptedCleanupDelivery{
				BackingChangePostgresInterruptedAdoptedCleanupDelivery: dormant},
		})
	}
	return nil
}
