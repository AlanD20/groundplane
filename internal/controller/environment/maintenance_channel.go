package environment

import (
	"context"
	"slices"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// MaintenanceChannel is composed only by the isolated Controller worker.
// Registration, Start, and reporting retain their native Agent authority.
type MaintenanceChannel struct {
	plan      upgrade.MaintenanceJournal
	owner     *Work
	starts    *workdispatch.AgentStarts
	catalogue []workexecution.Operation
}

func NewMaintenanceChannel(plan upgrade.MaintenanceJournal, owner *Work,
	catalogue []workexecution.Operation,
) (*MaintenanceChannel, error) {
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	if plan.Phase != upgrade.MaintenanceRepairing || owner == nil ||
		!slices.Contains(catalogue, workexecution.Environment) {
		return nil, maintenanceAssignmentChanged()
	}
	starts, err := workdispatch.NewAgentStarts(owner.queue, workdispatch.NewForwardGate(),
		[]workdispatch.AgentStartRegistration{{Operation: workexecution.Environment, Owner: owner}})
	if err != nil {
		return nil, err
	}
	return &MaintenanceChannel{plan: plan, owner: owner, starts: starts, catalogue: slices.Clone(catalogue)}, nil
}

func (channel *MaintenanceChannel) Operations() []workexecution.Operation {
	return slices.Clone(channel.catalogue)
}

func (channel *MaintenanceChannel) authorize(authorization agentregistration.WorkAuthorization) error {
	at := time.Now().UTC()
	agent, pinned := authorization.Identity(), channel.plan.ExpiredAssignment.Executor
	if at.Before(channel.plan.StartedAt) || !at.Before(channel.plan.Deadline) ||
		agent.Executor != workexecution.Agent || agent.HostID != pinned.HostID ||
		agent.AgentID != pinned.AgentID || agent.Generation < pinned.Generation {
		return maintenanceAssignmentChanged()
	}
	return nil
}

func (channel *MaintenanceChannel) authorizeAttempt(
	authorization agentregistration.WorkAuthorization, identity *agentpb.WorkAttemptIdentity,
) error {
	if err := channel.authorize(authorization); err != nil {
		return err
	}
	attempt, err := workexecution.DecodeAgentAttempt(identity, authorization.Identity())
	if err != nil {
		return err
	}
	pinned := channel.plan.ExpiredAssignment
	if attempt.TaskID != pinned.TaskID || attempt.WorkItemID != pinned.WorkItemID ||
		attempt.Number != pinned.Number+1 || attempt.Direction != workexecution.Recovery ||
		attempt.Input != pinned.Input || attempt.AssignedAt.Before(channel.plan.StartedAt) ||
		attempt.Deadline.After(channel.plan.Deadline) {
		return maintenanceAssignmentChanged()
	}
	return nil
}

func (channel *MaintenanceChannel) Ready(
	ctx context.Context, authorization agentregistration.WorkAuthorization,
	limits workexecution.AgentConcurrency, _ workdispatch.AgentReadiness,
) ([]workdispatch.Issue, error) {
	if err := channel.authorize(authorization); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithDeadline(ctx, channel.plan.Deadline)
	defer cancel()
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	identity := authorization.Identity()
	queue := channel.owner.queue
	current, err := queue.ReadExecutor(
		ctx,
		workexecution.Placement{Executor: identity.Executor, HostID: identity.HostID},
	)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(current.Record.Operations, channel.catalogue) || limits.Validate() != nil {
		return nil, maintenanceAssignmentChanged()
	}
	unavailable := slices.DeleteFunc(slices.Clone(channel.catalogue), func(operation workexecution.Operation) bool {
		return operation == workexecution.Environment
	})
	if current.Record.Identity == identity && current.Record.Ready &&
		current.Record.Capacity == limits.Capacity() &&
		current.Record.MaxConcurrentTasks == limits.Tasks &&
		current.Record.MaxParallelOperationsPerTask == limits.OperationsPerTask &&
		slices.Equal(current.Record.UnavailableOperations, unavailable) {
		return nil, nil
	}
	current.Record.MaxConcurrentTasks = limits.Tasks
	current.Record.MaxParallelOperationsPerTask = limits.OperationsPerTask
	change, err := workqueue.PrepareAvailability(current, identity, true, limits.Capacity(), unavailable)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := queue.Commit(ctx, workqueue.Change{Conditions: guards}, change)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return nil, err
	}
	if !result.Succeeded {
		return nil, errs.New(errs.KindAgentReadinessChanged, "maintenance Agent readiness changed before publication")
	}
	// The caller's authorization compares the previous executor revision.
	// Wait for the next authenticated request rather than dispatch with it.
	return nil, errs.New(errs.KindAgentReadinessChanged, "maintenance Agent readiness published")
}

func (channel *MaintenanceChannel) Dispatch(
	ctx context.Context, authorization agentregistration.WorkAuthorization, capacity int32, delivered map[string]string,
	send func(*agentpb.ControllerMessage) (bool, error),
) ([]workdispatch.Issue, error) {
	if err := channel.authorize(authorization); err != nil {
		return nil, err
	}
	if capacity <= 0 || delivered[channel.plan.ExpiredAssignment.WorkItemID] != "" {
		return nil, nil
	}
	if complete, err := channel.CleanupComplete(ctx); complete || err != nil {
		return nil, err
	}
	assignment, err := channel.owner.AssignMaintenanceRetry(ctx, channel.plan, authorization)
	if err != nil {
		return nil, err
	}
	sent, err := send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_EnvironmentProvisionAssignment{
		EnvironmentProvisionAssignment: assignment,
	}})
	if sent && err == nil {
		delivered[assignment.Attempt.WorkItemId] = assignment.Attempt.AttemptId
	}
	return nil, err
}

func (channel *MaintenanceChannel) AccountJournal(
	ctx context.Context, authorization agentregistration.WorkAuthorization, attemptID string,
	expected *agentpb.WorkAttemptIdentity,
) error {
	if err := channel.authorize(authorization); err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, channel.plan.Deadline)
	defer cancel()
	queue := channel.owner.queue
	stored, err := queue.ReadJournalAttempt(ctx, attemptID)
	if err != nil {
		return err
	}
	pinned, attempt := channel.plan.ExpiredAssignment, stored.Attempt
	if attempt.TaskID != pinned.TaskID || attempt.WorkItemID != pinned.WorkItemID {
		return maintenanceAssignmentChanged()
	}
	return workdispatch.AccountAgentJournal(ctx, queue, authorization, attemptID, expected)
}

func (channel *MaintenanceChannel) Start(
	ctx context.Context, authorization agentregistration.WorkAuthorization, request *agentpb.WorkStartRequest,
) (*agentpb.WorkStartAck, error) {
	if err := channel.authorizeAttempt(authorization, request.GetAttempt()); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithDeadline(ctx, channel.plan.Deadline)
	defer cancel()
	return channel.starts.Start(ctx, authorization, request)
}

func (channel *MaintenanceChannel) ReportEnvironmentProvision(
	ctx context.Context, authorization agentregistration.WorkAuthorization,
	request *agentpb.EnvironmentProvisionResultRequest,
) (*agentpb.EnvironmentProvisionResultAck, error) {
	if err := channel.authorizeAttempt(authorization, request.GetAttempt()); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithDeadline(ctx, channel.plan.Deadline)
	defer cancel()
	return channel.owner.ReportEnvironmentProvision(ctx, authorization, request)
}

// CleanupComplete reads accepted Agent evidence. A released slot alone is
// insufficient to restore the Controller with this operation marked repaired.
func (channel *MaintenanceChannel) CleanupComplete(ctx context.Context) (bool, error) {
	pinned := channel.plan.ExpiredAssignment
	ctx, cancel := context.WithDeadline(ctx, channel.plan.Deadline)
	defer cancel()
	view, err := channel.owner.queue.ReadWork(ctx, pinned.TaskID, pinned.WorkItemID, 0)
	if err != nil {
		return false, err
	}
	item := view.Item.Item
	if item.AttemptNumber <= pinned.Number || item.ActiveAttemptID != "" {
		return false, nil
	}
	if item.AttemptNumber != pinned.Number+1 || item.Phase != workexecution.Settled ||
		item.Cleanup != workexecution.CleanupComplete || item.Outcome != workexecution.Failed ||
		item.Operation != workexecution.Environment || view.Task.Task.Action != workexecution.ActionCreate {
		return false, maintenanceAssignmentChanged()
	}
	_, last, err := channel.owner.queue.ReadAttempt(ctx, pinned.TaskID, pinned.WorkItemID,
		item.AttemptNumber, view.ReadRevision)
	if err != nil {
		return false, err
	}
	attempt := last.Attempt
	if attempt.StartedAt == nil || attempt.FinishedAt == nil || attempt.Outcome != workexecution.Succeeded ||
		attempt.Direction != workexecution.Recovery || attempt.Input != pinned.Input ||
		attempt.Executor.HostID != pinned.Executor.HostID || attempt.Executor.AgentID != pinned.Executor.AgentID ||
		attempt.Executor.Generation < pinned.Executor.Generation || attempt.AssignedAt.Before(channel.plan.StartedAt) ||
		attempt.Deadline.After(channel.plan.Deadline) {
		return false, maintenanceAssignmentChanged()
	}
	accepted, err := channel.owner.records.ReadResult(ctx, attempt, view.ReadRevision)
	if err != nil {
		return false, err
	}
	if !accepted.Record.Report.HelpersAbsent {
		return false, maintenanceAssignmentChanged()
	}
	return true, nil
}
