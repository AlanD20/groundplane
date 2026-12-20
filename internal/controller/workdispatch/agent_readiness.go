package workdispatch

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type AgentReadiness struct {
	Staging                              bool
	PublicIngress                        bool
	RemoteImage                          bool
	RemoteGitImage                       bool
	PrivateOrigin                        bool
	BackingChange                        bool
	BackingPostgresConnected             bool
	BackingPostgresLogicalInterruption   bool
	BackingPostgresManaged               bool
	BackingPostgresManagedFenceRecovery  bool
	BackingPostgresManagedPrivateCleanup bool
	BackingPostgresManagedRollback       bool
	ManagedPostgresAdoption              bool
	BackingPostgresRuntimeChange         bool
	BackingPostgresBridgeRetirement      bool
	BackingMySQLDirect                   bool
	BackingPostgresStoppedCleanup        bool
	BackingPostgresRecoveredAdoption     bool
	BackingPostgresOriginalRecovery      bool
	SendInterruptedBackingRecovery       func(*agentpb.ControllerMessage) error
	RefreshWorkAuthorization             func(context.Context) (agentregistration.WorkAuthorization, error)
	CanSendMySQLRecovery                 func() bool
	CanSendLogicalPostgresRecovery       func() bool
	CanSendPostgresReplicationRecovery   func() bool
}

// Ready enables only the current authenticated process. It inventories durable
// reservations before enabling admission. Unresolved older attempts retain both
// their slots and claims; readiness never asserts their effects have stopped.
// Free slots can serve unrelated work without adopting any older assignment.
func (delivery *AgentDeliveries) Ready(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	limits workexecution.AgentConcurrency,
	readiness AgentReadiness,
) ([]Issue, error) {
	if delivery == nil || ctx == nil || limits.Validate() != nil {
		return nil, errs.New(errs.KindInternal, "Agent readiness requires configured capacity")
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	identity := authorization.Identity()
	if identity.Executor != workexecution.Agent {
		return nil, errs.New(errs.KindStateConflict, "Agent readiness requires an Agent identity")
	}
	current, err := delivery.queue.ReadExecutor(
		ctx,
		workexecution.Placement{Executor: identity.Executor, HostID: identity.HostID},
	)
	if err != nil {
		return nil, err
	}
	if current.Revision == 0 || current.Record.Identity != identity {
		return nil, errs.New(errs.KindStateConflict, "Agent process changed before readiness")
	}
	var unavailable []workexecution.Operation
	for _, operation := range current.Record.Operations {
		switch operation {
		case workexecution.Backup, workexecution.BackupPrune, workexecution.Restore:
			if !readiness.Staging {
				unavailable = append(unavailable, operation)
			}
		case workexecution.PublicIngress:
			if !readiness.PublicIngress || delivery.publicIngress == nil {
				unavailable = append(unavailable, operation)
			}
		case workexecution.BackingChange:
			if !readiness.Staging || !readiness.BackingChange || delivery.backingChange == nil {
				unavailable = append(unavailable, operation)
			}
		case workexecution.RemoteImage:
			if !readiness.RemoteImage || delivery.remoteImage == nil {
				unavailable = append(unavailable, operation)
			}
		case workexecution.PrivateOrigin:
			if !readiness.PrivateOrigin || delivery.privateOrigin == nil {
				unavailable = append(unavailable, operation)
			}
		}
	}
	backingChangeAvailable := slices.Contains(current.Record.Operations, workexecution.BackingChange) &&
		!slices.Contains(unavailable, workexecution.BackingChange)
	connectedPostgres := readiness.BackingPostgresConnected && backingChangeAvailable
	logicalPostgres := readiness.BackingPostgresLogicalInterruption && connectedPostgres
	managedPostgres := readiness.BackingPostgresManaged && connectedPostgres
	managedPostgresRollback := readiness.BackingPostgresManagedRollback && managedPostgres
	managedPostgresAdoption := readiness.ManagedPostgresAdoption && managedPostgres
	postgresRuntimeChange := readiness.BackingPostgresRuntimeChange && connectedPostgres
	directMySQL := readiness.BackingMySQLDirect && backingChangeAvailable
	mySQLRecovery := directMySQL && readiness.SendInterruptedBackingRecovery != nil
	logicalRecovery := logicalPostgres && readiness.SendInterruptedBackingRecovery != nil
	replicationRecovery := postgresRuntimeChange && readiness.BackingPostgresBridgeRetirement &&
		readiness.SendInterruptedBackingRecovery != nil
	if current.Record.Ready && current.Record.Capacity == limits.Capacity() &&
		current.Record.MaxConcurrentTasks == limits.Tasks &&
		current.Record.MaxParallelOperationsPerTask == limits.OperationsPerTask &&
		current.Record.BackingPostgresConnected == connectedPostgres &&
		current.Record.BackingPostgresLogicalInterruption == logicalPostgres &&
		current.Record.BackingPostgresManaged == managedPostgres &&
		current.Record.BackingPostgresManagedRollback == managedPostgresRollback &&
		current.Record.ManagedPostgresAdoption == managedPostgresAdoption &&
		current.Record.BackingPostgresRuntimeChange == postgresRuntimeChange &&
		current.Record.BackingMySQLDirect == directMySQL &&
		slices.Equal(current.Record.UnavailableOperations, unavailable) {
		if logicalRecovery || mySQLRecovery || replicationRecovery {
			return delivery.retryInterruptedReadbacks(
				ctx,
				authorization,
				readiness,
				logicalRecovery,
				mySQLRecovery,
				replicationRecovery,
			)
		}
		return nil, nil
	}
	var issues []Issue
	var deferredBackingChanges []workqueue.Delivery
	deferBackingRecovery := (mySQLRecovery || logicalPostgres || readiness.BackingPostgresBridgeRetirement) &&
		readiness.RefreshWorkAuthorization != nil
	if current.Record.Ready {
		// The initial Ready can precede the staging inventory. Reconcile only
		// older Backing Changes as staging becomes available, while their
		// durable admission fence still permits unrelated work to proceed.
		if slices.Contains(current.Record.UnavailableOperations, workexecution.BackingChange) &&
			!slices.Contains(
				unavailable,
				workexecution.BackingChange,
			) && readiness.SendInterruptedBackingRecovery != nil {
			interrupted, err := delivery.queue.InterruptedBackingChangeDeliveries(ctx, identity)
			if err != nil {
				return nil, err
			}
			for _, prior := range interrupted {
				if deferBackingRecovery {
					deferredBackingChanges = append(deferredBackingChanges, prior)
					continue
				}
				if err := delivery.reconcileBackingChange(ctx, prior.Attempt.Attempt, authorization, readiness); err != nil {
					issues = append(issues, Issue{TaskID: prior.Item.Item.TaskID, WorkID: prior.Item.Item.ID, Err: err})
				}
			}
		}
	} else {
		interrupted, err := delivery.queue.InterruptedDeliveries(ctx, identity)
		if err != nil {
			return nil, err
		}
		for _, prior := range interrupted {
			attempt := prior.Attempt.Attempt
			if prior.Item.Item.Operation == workexecution.Resolver {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.resolvers.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.BackingProvision {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.backings.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.BackupPrune ||
				prior.Item.Item.Operation == workexecution.Backup ||
				prior.Item.Item.Operation == workexecution.Restore {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.backups.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}

			if prior.Item.Item.Operation == workexecution.PublicIngress {
				if err := delivery.reconcilePublicIngress(ctx, attempt, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.BackingChange {
				if deferBackingRecovery {
					deferredBackingChanges = append(deferredBackingChanges, prior)
					continue
				}
				if err := delivery.reconcileBackingChange(ctx, attempt, authorization, readiness); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.RemoteImage {
				if err := delivery.reconcileRemoteImage(ctx, attempt, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.PrivateOrigin {
				if err := delivery.reconcilePrivateOrigin(ctx, attempt, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.Environment {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.environments.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.Attach {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.attaches.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.EntryConfiguration {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.entries.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.Component {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.components.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.Network {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.networks.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.ServiceRemoval {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.removals.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.ServiceLifecycle {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.lifecycles.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.Volume {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.volumes.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.Detach {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.detaches.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.Hierarchy {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.hierarchy.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.Script {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.scripts.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.ReleaseRestoration {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.restorations.ReconcileInterrupted(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.Release && attempt.Direction == workexecution.Recovery {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if err := delivery.releases.SettleInterruptedRecovery(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			if prior.Item.Item.Operation == workexecution.Release && attempt.Direction == workexecution.Forward {
				view, err := delivery.queue.ReadResume(
					ctx,
					attempt.TaskID,
					attempt.WorkItemID,
					attempt.ID,
					attempt.Executor,
				)
				if err != nil {
					return issues, err
				}
				if view.Attempt.Attempt.FinishedAt != nil {
					continue
				}
				if view.Checkpoint.Record == nil {
					if err := delivery.releases.RejectInterruptedBeforeEffects(ctx, view, authorization); err != nil {
						issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
					}
					continue
				}
				if err := delivery.releases.QueueInterruptedRecovery(ctx, view, authorization); err != nil {
					issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
				}
				continue
			}
			issues = append(issues, Issue{TaskID: prior.Item.Item.TaskID, WorkID: prior.Item.Item.ID,
				Err: errs.New(
					errs.KindStateConflict,
					"previous Agent process has unresolved work; its execution slot and resource claims remain reserved",
				)})
		}
		if _, err := delivery.queue.Deliveries(ctx, identity); err != nil {
			return issues, err
		}
	}
	current.Record.MaxConcurrentTasks = limits.Tasks
	current.Record.MaxParallelOperationsPerTask = limits.OperationsPerTask
	current.Record.BackingPostgresConnected = connectedPostgres
	current.Record.BackingPostgresLogicalInterruption = logicalPostgres
	current.Record.BackingPostgresManaged = managedPostgres
	current.Record.BackingPostgresManagedRollback = managedPostgresRollback
	current.Record.ManagedPostgresAdoption = managedPostgresAdoption
	current.Record.BackingPostgresRuntimeChange = postgresRuntimeChange
	current.Record.BackingMySQLDirect = directMySQL
	change, err := workqueue.PrepareAvailability(current, identity, true, limits.Capacity(), unavailable)
	if err != nil {
		return issues, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := delivery.queue.Commit(ctx, workqueue.Change{Conditions: guards}, change)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return issues, err
	}
	if !result.Succeeded {
		return issues, errs.New(errs.KindAgentReadinessChanged,
			"Agent readiness changed during publication; recheck current ownership before dispatch")
	}
	if deferBackingRecovery &&
		(len(deferredBackingChanges) != 0 || logicalRecovery && canSendLogicalPostgresRecovery(readiness) ||
			mySQLRecovery && canSendMySQLRecovery(readiness) ||
			replicationRecovery && canSendPostgresReplicationRecovery(readiness)) {
		// Readiness changes the executor's revision, which is part of the
		// authenticated session fence used to prepare a readback lease.
		current, err := readiness.RefreshWorkAuthorization(ctx)
		if err != nil {
			return issues, err
		}
		if current.Identity() != identity {
			return issues, errs.New(errs.KindAgentReadinessChanged, "Agent process changed during readiness")
		}
		if len(deferredBackingChanges) == 0 {
			retries, err := delivery.retryInterruptedReadbacks(
				ctx,
				current,
				readiness,
				logicalRecovery,
				mySQLRecovery,
				replicationRecovery,
			)
			return append(issues, retries...), err
		}
		for _, prior := range deferredBackingChanges {
			if err := delivery.reconcileBackingChange(ctx, prior.Attempt.Attempt, current, readiness); err != nil {
				issues = append(issues, Issue{TaskID: prior.Item.Item.TaskID, WorkID: prior.Item.Item.ID, Err: err})
			}
		}
	}
	return issues, nil
}
