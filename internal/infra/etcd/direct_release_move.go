package etcd

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// DirectReleaseMoveSource binds the host-local rollout to the exact incumbent
// ingress reservation. The ordinary Release lineage remains global.
type DirectReleaseMoveSource struct {
	EdgeHostID  string                        `json:"edge_host_id"`
	Reservation publicingress.MoveReservation `json:"reservation"`
}

func (request DirectReleasePreparation) validateMoveSource() error {
	if request.Move == nil {
		return nil
	}
	move := request.Move.Reservation
	predecessor := request.Predecessor
	if !move.ValidForEdge(request.Move.EdgeHostID) || request.Remote == nil || request.GroupID != "" ||
		len(request.PrivateOriginRouteIDs) == 0 || request.Intent.OperationKind != release.OperationDeploy ||
		request.Intent.OnFailure != release.OnFailureSwitchBack ||
		move.TaskID != request.Configuration.TaskID || move.TaskID != request.Intent.OriginatingTaskID ||
		move.EnvironmentID != request.Intent.EnvironmentID || move.ServiceID != request.Intent.ServiceID ||
		move.DestinationHostID != request.Remote.Executor.HostID ||
		request.Configuration.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: move.DestinationHostID}) ||
		move.SourceReleaseID != request.Intent.PriorServingReleaseID || move.SourceReleaseID == request.Intent.ID ||
		request.Configuration.Prior != nil || request.Configuration.PriorRevision != 0 || len(request.Hooks) != 0 ||
		predecessor.Serving != nil || predecessor.RuntimeRevision != 0 || predecessor.RetainedPriorReleaseID != "" ||
		len(predecessor.CurrentArtifact) != 0 ||
		len(predecessor.RetainedPriorArtifact) != 0 {
		return invalidDirectReleaseMove()
	}
	return nil
}

func (request DirectReleasePreparation) matchesMoveTask(task workexecution.Task) bool {
	if request.Move == nil {
		return task.Action != workexecution.ActionMove
	}
	move := request.Move.Reservation
	return task.Action == workexecution.ActionMove && task.ID == move.TaskID && task.TargetID == move.ServiceID &&
		task.Scope.EnvironmentID == move.EnvironmentID && task.Scope.ProjectID == request.Intent.Workspace.ProjectID &&
		task.Scope.TenantID == request.Intent.Workspace.TenantID &&
		task.ExpectedItems == request.WorkItemCount()
}

func (request DirectReleasePreparation) moveWorkItems(
	task workexecution.Task,
) (workexecution.Item, workexecution.Item) {
	move := request.Move.Reservation
	edgeHostID := request.Move.EdgeHostID
	dependencies := make([]string, 1, 1+len(request.PrivateOriginRouteIDs))
	dependencies[0] = request.Configuration.WorkItemID
	for _, routeID := range request.PrivateOriginRouteIDs {
		dependencies = append(dependencies, DirectReleasePrivateOriginWorkID(task, routeID))
	}
	at := task.CreatedAt
	edge := workexecution.Item{
		ID:     ids.DeriveAt(ids.KindWorkItem, at, task.ID, "move-ingress"),
		TaskID: task.ID, Operation: workexecution.PublicIngress, TargetID: edgeHostID,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: edgeHostID},
		Claims: []workexecution.Claim{
			{HostID: edgeHostID, ScopeID: edgeHostID},
		}, Dependencies: dependencies,
		Phase: workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput},
		Cleanup: workexecution.CleanupNone, CreatedAt: at, UpdatedAt: at, Deadline: task.Deadline,
	}
	cleanup := workexecution.Item{
		ID:     ids.DeriveAt(ids.KindWorkItem, at, task.ID, "move-source-cleanup"),
		TaskID: task.ID, Operation: workexecution.ServiceLifecycle, TargetID: move.ServiceID, TargetName: task.TargetName,
		Placement: workexecution.Placement{
			Executor: workexecution.Agent,
			HostID:   move.SourceHostID,
		},
		Claims: []workexecution.Claim{
			{HostID: move.SourceHostID, ScopeID: move.ServiceID},
		}, Dependencies: []string{edge.ID},
		Phase: workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput},
		Cleanup: workexecution.CleanupNone, CreatedAt: at, UpdatedAt: at, Deadline: task.Deadline,
	}
	return edge, cleanup
}

func (request DirectReleasePreparation) moveDiscardWorkItem(task workexecution.Task) workexecution.Item {
	hostID := request.Move.Reservation.DestinationHostID
	return workexecution.Item{
		ID: workexecution.MoveDestinationDiscardWorkID(task), TaskID: task.ID,
		Operation: workexecution.ServiceLifecycle, TargetID: task.TargetID, TargetName: task.TargetName,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: hostID},
		Claims:    []workexecution.Claim{{HostID: hostID, ScopeID: task.TargetID}},
		Phase:     workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput},
		Cleanup: workexecution.CleanupNone, CreatedAt: task.CreatedAt, UpdatedAt: task.CreatedAt, Deadline: task.Deadline,
	}
}

// MatchMoveWork verifies the captured membership of the edge or cleanup item.
// Retry and materialization may change execution state while leaving membership intact.
func (request DirectReleasePreparation) MatchMoveWork(
	task workexecution.Task,
	item workexecution.Item,
) error {
	if request.Move == nil || request.validateMoveSource() != nil ||
		!request.matchesMoveTask(task) {
		return invalidDirectReleaseMove()
	}
	edge, cleanup := request.moveWorkItems(task)
	expected := edge
	if item.Operation == workexecution.ServiceLifecycle {
		expected = cleanup
	}
	return matchMoveMember(item, expected)
}

// MatchMoveDiscardWork verifies the only Work allowed to discard the destination.
func (request DirectReleasePreparation) MatchMoveDiscardWork(task workexecution.Task, item workexecution.Item) error {
	if request.Move == nil || request.validateMoveSource() != nil || !request.matchesMoveTask(task) {
		return invalidDirectReleaseMove()
	}
	return matchMoveMember(item, request.moveDiscardWorkItem(task))
}

func matchMoveMember(item, expected workexecution.Item) error {
	if !matchesDirectReleaseMember(item, expected) {
		return invalidDirectReleaseMove()
	}
	return nil
}

func matchesDirectReleaseMember(item, expected workexecution.Item) bool {
	return item.ID == expected.ID && item.TaskID == expected.TaskID && item.Operation == expected.Operation &&
		item.TargetID == expected.TargetID && item.TargetName == expected.TargetName && item.Placement == expected.Placement &&
		item.CreatedAt.Equal(expected.CreatedAt) && slices.Equal(item.Claims, expected.Claims) &&
		slices.Equal(item.Dependencies, expected.Dependencies)
}

func invalidDirectReleaseMove() error {
	return errs.New(
		errs.KindStateConflict,
		"Move work requires the exact captured ingress reservation and host membership",
	)
}
