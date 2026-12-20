package workdispatch

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func isManagedPostgresAdoptionWork(view workqueue.ResumeView) bool {
	task, item := view.Work.Task.Task, view.Work.Item.Item
	return task.Action == workexecution.ActionUpdate && item.Operation == workexecution.BackingChange &&
		item.ID == backingrecords.ManagedPostgresAdoptionWorkID(task)
}

func (delivery *AgentDeliveries) managedPostgresAdoptionAssignment(ctx context.Context, view workqueue.ResumeView,
) (*agentpb.ControllerMessage, error) {
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	if !task.PublicationComplete || !view.CurrentExecutor || !view.ActiveAttempt ||
		attempt.Direction == workexecution.Forward &&
			(attempt.StartedAt != nil || task.Stop != nil || item.ForwardRevoked) ||
		workexecution.ValidateDelivery(item, attempt) != nil {
		return nil, invalidManagedPostgresAdoptionDelivery()
	}
	assignment, err := delivery.backingChange.LoadManagedPostgresAdoptionAssignment(ctx, view)
	if err != nil {
		return nil, err
	}
	expected, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || assignment == nil || executionplan.RejectUnknown(assignment) != nil ||
		!proto.Equal(expected, assignment.GetAttempt()) {
		clear(assignment.GetIncumbentArtifact())
		clear(assignment.GetPrimaryArtifact())
		clear(assignment.GetProxyArtifact())
		clear(assignment.GetRecovery())
		return nil, invalidManagedPostgresAdoptionDelivery()
	}
	return &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_ManagedPostgresAdoptionAssignment{
		ManagedPostgresAdoptionAssignment: assignment,
	}}, nil
}

func invalidManagedPostgresAdoptionDelivery() error {
	return errs.New(errs.KindStateConflict, "Managed PostgreSQL adoption delivery differs from its saved attempt")
}
