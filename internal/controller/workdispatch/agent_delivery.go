package workdispatch

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/attachexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// AgentDeliveries joins bounded scheduling and immutable assignment delivery.
// Sending input grants no effects: the Agent must obtain Start and checkpoints.
type AgentDeliveries struct {
	publicIngress PublicIngressDeliveryOwner
	backingChange BackingChangeDeliveryOwner
	remoteImage   RemoteImageDeliveryOwner
	privateOrigin PrivateOriginDeliveryOwner
	resolvers     ResolverDeliveryOwner
	backings      BackingDeliveryOwner
	environments  EnvironmentDeliveryOwner
	queue         *workqueue.Repository
	scheduler     *Scheduler
	releases      ReleaseDeliveryOwner
	restorations  ReleaseRestorationDeliveryOwner
	scripts       ScriptDeliveryOwner
	hierarchy     HierarchyDeliveryOwner
	detaches      DetachDeliveryOwner
	attaches      AttachDeliveryOwner
	networks      NetworkDeliveryOwner
	components    ComponentDeliveryOwner
	entries       EntryDeliveryOwner
	volumes       VolumeDeliveryOwner
	lifecycles    LifecycleDeliveryOwner
	removals      ServiceRemovalDeliveryOwner
	backups       BackupDeliveryOwner
}

func NewAgentDeliveries(
	queue *workqueue.Repository,
	scheduler *Scheduler,
	releases ReleaseDeliveryOwner,
	scripts ScriptDeliveryOwner,
	hierarchy HierarchyDeliveryOwner,
	volumes VolumeDeliveryOwner,
	networks NetworkDeliveryOwner,
	detaches DetachDeliveryOwner,
	components ComponentDeliveryOwner,
	entries EntryDeliveryOwner,
	attaches AttachDeliveryOwner,
	lifecycles LifecycleDeliveryOwner,
	removals ServiceRemovalDeliveryOwner,
	backups BackupDeliveryOwner,
	environments EnvironmentDeliveryOwner,
	restorations ReleaseRestorationDeliveryOwner,
	backings BackingDeliveryOwner,
	resolvers ResolverDeliveryOwner,
) (*AgentDeliveries, error) {
	if resolvers == nil {
		return nil, errs.New(errs.KindInternal, "Agent delivery requires a DNS resolver owner")
	}
	if restorations == nil {
		return nil, errs.New(
			errs.KindInternal,
			"Agent delivery requires a captured Release restoration owner",
		)
	}
	if environments == nil || backings == nil {
		return nil, errs.New(
			errs.KindInternal,
			"Agent delivery requires an Environment provisioning owner",
		)
	}
	if backups == nil {
		return nil, errs.New(errs.KindInternal, "Agent delivery requires a Backup owner")
	}
	if lifecycles == nil || removals == nil {
		return nil, errs.New(errs.KindInternal, "Agent delivery requires a Service lifecycle owner")
	}
	if queue == nil || scheduler == nil || scheduler.queue != queue || releases == nil ||
		scripts == nil ||
		hierarchy == nil ||
		volumes == nil ||
		networks == nil ||
		detaches == nil ||
		components == nil ||
		entries == nil ||
		attaches == nil ||
		scheduler.forward == nil {
		return nil, errs.New(
			errs.KindInternal,
			"Agent delivery requires one queue, scheduler and Release owner",
		)
	}
	return &AgentDeliveries{
		resolvers:    resolvers,
		backings:     backings,
		environments: environments,
		restorations: restorations,
		backups:      backups,
		removals:     removals,
		queue:        queue,
		scheduler:    scheduler,
		releases:     releases,
		scripts:      scripts,
		hierarchy:    hierarchy,
		volumes:      volumes,
		networks:     networks,
		detaches:     detaches,
		components:   components,
		entries:      entries,
		attaches:     attaches,
		lifecycles:   lifecycles,
	}, nil
}

// Dispatch keeps delivered identity only for currently reserved slots. A new
// stream starts with an empty map and redelivers saved attempts, never creates
// replacement attempts merely because a response was lost.
func (delivery *AgentDeliveries) Dispatch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	capacity int32,
	delivered map[string]string,
	send func(*agentpb.ControllerMessage) (bool, error),
) ([]Issue, error) {
	if delivery == nil || ctx == nil || capacity < 0 || capacity > 256 || delivered == nil ||
		send == nil {
		return nil, errs.New(errs.KindInternal, "Agent dispatch arguments are invalid")
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	identity := authorization.Identity()
	if identity.Executor != workexecution.Agent {
		return nil, errs.New(errs.KindStateConflict, "Agent dispatch requires an Agent identity")
	}
	placement := workexecution.Placement{Executor: identity.Executor, HostID: identity.HostID}
	registration, err := delivery.queue.ReadExecutor(ctx, placement)
	if err != nil {
		return nil, err
	}
	if registration.Revision == 0 || registration.Record.Identity != identity ||
		!registration.Record.Ready {
		return nil, errs.New(
			errs.KindStateConflict,
			"Agent must finish startup reconciliation before dispatch",
		)
	}
	if capacity > 0 {
		release, allowed := delivery.scheduler.forward.Begin(ctx)
		if !allowed {
			capacity = 0
		} else {
			defer release()
		}
	}
	var issues []Issue
	if capacity > 0 {
		cursor, err := delivery.queue.ReadSchedulerCursor(ctx, placement)
		if err != nil {
			return nil, err
		}
		sweep, err := delivery.scheduler.Schedule(
			ctx,
			identity,
			cursor.Record.After,
			time.Now().UTC(),
		)
		if err != nil {
			return nil, err
		}
		issues = append(issues, sweep.Issues...)
		if sweep.Next != cursor.Record.After {
			change, err := workqueue.PrepareSchedulerCursor(cursor, registration, sweep.Next)
			if err != nil {
				return issues, err
			}
			result, err := delivery.queue.Commit(ctx, workqueue.Change{Conditions: guards}, change)
			keyvalue.ClearValues(result.FailureReads)
			keyvalue.ClearMutationValues(change.Mutations)
			if err != nil {
				return issues, err
			}
			// A competing sweep may win the cursor CAS. Its durable assignments
			// are still the source of delivery; never repeat an effect here.
		}
	}
	allAssignments, err := delivery.queue.DispatchDeliveries(ctx, identity)
	if err != nil {
		return issues, err
	}
	assignments := allAssignments[:0]
	for _, assignment := range allAssignments {
		attempt := assignment.Attempt.Attempt
		if attempt.Executor == identity {
			assignments = append(assignments, assignment)
			continue
		}
		if delivery.backingChange == nil {
			continue
		}
		view, err := delivery.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
		if err == nil && view.ActiveAttempt && view.Attempt.Attempt.FinishedAt == nil &&
			isManagedPostgresAdoptionWork(view) {
			err = delivery.backingChange.ReconcileManagedPostgresAdoption(ctx, view, authorization)
		}
		if err != nil {
			issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
		}
	}
	active := make(map[string]string, len(assignments))
	for _, assignment := range assignments {
		active[assignment.Item.Item.ID] = assignment.Attempt.Attempt.ID
	}
	for workID, attemptID := range delivered {
		if active[workID] != attemptID {
			delete(delivered, workID)
		}
	}
	// Settle expired unstarted Network and Environment assignments and
	// reconcile expired adoption assignments even when all Agent
	// slots are occupied; repeatedly delivering an already expired attempt cannot
	// obtain Start.
	for _, assignment := range assignments {
		attempt := assignment.Attempt.Attempt
		at := time.Now().UTC()
		operation := assignment.Item.Item.Operation
		adoptionCandidate := operation == workexecution.BackingChange && attempt.Direction == workexecution.Forward
		if at.Before(attempt.Deadline) || !adoptionCandidate &&
			(operation != workexecution.Network && operation != workexecution.Environment || attempt.StartedAt != nil) {
			continue
		}
		view, err := delivery.queue.ReadResume(
			ctx,
			attempt.TaskID,
			attempt.WorkItemID,
			attempt.ID,
			identity,
		)
		if err != nil {
			return issues, err
		}
		if !view.ActiveAttempt || !adoptionCandidate && view.Attempt.Attempt.StartedAt != nil {
			continue
		}
		var expireErr error
		switch operation {
		case workexecution.Network:
			expireErr = delivery.networks.ExpireUnstarted(ctx, view, authorization, at)
		case workexecution.Environment:
			expireErr = delivery.environments.ExpireUnstarted(ctx, view, authorization, at)
		case workexecution.BackingChange:
			if delivery.backingChange != nil && isManagedPostgresAdoptionWork(view) {
				expireErr = delivery.backingChange.ReconcileManagedPostgresAdoption(ctx, view, authorization)
			}
		}
		if expireErr != nil {
			issues = append(
				issues,
				Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: expireErr},
			)
		}
	}
	// Cancel hints use no worker capacity and must be sent even when every slot
	// is occupied. Durable Stop/revocation remains the authority; a hint cannot
	// release claims or cancel a captured recovery attempt.
	for _, assignment := range assignments {
		attempt := assignment.Attempt.Attempt
		if attempt.Direction != workexecution.Forward {
			continue
		}
		view, err := delivery.queue.ReadResume(
			ctx,
			attempt.TaskID,
			attempt.WorkItemID,
			attempt.ID,
			identity,
		)
		if err != nil {
			return issues, err
		}
		task, item := view.Work.Task.Task, view.Work.Item.Item
		stopped := task.Stop != nil && !workexecution.PermitsStoppedCompensation(task, item)
		if !view.ActiveAttempt || !stopped && !item.ForwardRevoked {
			continue
		}
		wire, err := workexecution.EncodeAgentAttempt(attempt)
		if err != nil {
			return issues, err
		}
		_, err = send(
			&agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_WorkCancel{
					WorkCancel: &agentpb.WorkCancel{Attempt: wire},
				},
			},
		)
		if err != nil {
			return issues, err
		}
	}
	for _, assignment := range assignments {
		if capacity == 0 {
			break
		}
		if !registration.Record.Allows(assignment.Item.Item.Operation) {
			continue
		}
		attempt := assignment.Attempt.Attempt
		if delivered[attempt.WorkItemID] == attempt.ID {
			continue
		}
		view, err := delivery.queue.ReadResume(
			ctx,
			attempt.TaskID,
			attempt.WorkItemID,
			attempt.ID,
			identity,
		)
		if err != nil {
			return issues, err
		}
		if !view.ActiveAttempt {
			continue
		}
		if isManagedPostgresAdoptionWork(view) && !registration.Record.AllowsManagedPostgresAdoption() {
			continue
		}
		message, err := delivery.message(ctx, view)
		if err != nil {
			issues = append(
				issues,
				Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err},
			)
			continue
		}
		sent, err := send(message)
		clear(message.GetManagedPostgresAdoptionAssignment().GetIncumbentArtifact())
		clear(message.GetManagedPostgresAdoptionAssignment().GetPrimaryArtifact())
		clear(message.GetManagedPostgresAdoptionAssignment().GetProxyArtifact())
		clear(message.GetManagedPostgresAdoptionAssignment().GetRecovery())
		workexecution.ClearScriptAssignment(message.GetScriptWorkAssignment())
		attachexecution.ClearRemoval(message.GetAttachRemovalAssignment().GetRemoval())
		attachexecution.ClearRecoveryAssignment(message.GetAttachRecoveryAssignment())
		attachexecution.ClearProvision(message.GetAttachProvisionAssignment().GetProvision())
		if err != nil {
			return issues, err
		}
		if !sent {
			break
		}
		delivered[attempt.WorkItemID] = attempt.ID
		capacity--
	}
	return issues, nil
}
