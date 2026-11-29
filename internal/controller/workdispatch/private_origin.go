package workdispatch

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type PrivateOriginDeliveryOwner interface {
	LoadWorkAssignment(context.Context, workqueue.ResumeView) (*agentpb.PrivateOriginAssignment, error)
	ReconcileInterrupted(context.Context, workqueue.ResumeView, agentregistration.WorkAuthorization) error
}

func (delivery *AgentDeliveries) ConfigurePrivateOrigin(owner PrivateOriginDeliveryOwner) error {
	if delivery == nil || owner == nil || delivery.privateOrigin != nil {
		return errs.New(errs.KindInternal, "private origin delivery is missing or already configured")
	}
	delivery.privateOrigin = owner
	return nil
}

func (delivery *AgentDeliveries) privateOriginAssignment(ctx context.Context, view workqueue.ResumeView,
) (*agentpb.ControllerMessage, error) {
	if delivery.privateOrigin == nil {
		return nil, errs.New(errs.KindStateConflict, "private origin delivery is unavailable")
	}
	assignment, err := delivery.privateOrigin.LoadWorkAssignment(ctx, view)
	if err != nil {
		return nil, err
	}
	wanted := view.Attempt.Attempt
	attempt, _, err := ingressexecution.DecodePrivateOriginAssignment(assignment, wanted.Executor)
	if err != nil || !workexecution.SameAssignment(attempt, wanted) {
		return nil, errs.New(errs.KindStateConflict, "private origin delivery differs from its captured assignment")
	}
	return &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_PrivateOriginAssignment{
		PrivateOriginAssignment: assignment,
	}}, nil
}

func (delivery *AgentDeliveries) reconcilePrivateOrigin(ctx context.Context, attempt workexecution.Attempt,
	authorization agentregistration.WorkAuthorization,
) error {
	if delivery.privateOrigin == nil {
		return errs.New(errs.KindStateConflict, "private origin reconciliation is unavailable")
	}
	view, err := delivery.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
	if err != nil || view.Attempt.Attempt.FinishedAt != nil {
		return err
	}
	return delivery.privateOrigin.ReconcileInterrupted(ctx, view, authorization)
}
