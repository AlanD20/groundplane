package workdispatch

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (delivery *AgentDeliveries) reconcileBackingChange(ctx context.Context, attempt workexecution.Attempt,
	authorization agentregistration.WorkAuthorization, readiness AgentReadiness,
) error {
	if delivery.backingChange == nil {
		return errs.New(errs.KindStateConflict, "Backing Service change reconciliation is unavailable")
	}
	view, err := delivery.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
	if err != nil || view.Attempt.Attempt.FinishedAt != nil {
		return err
	}
	if isManagedPostgresAdoptionWork(view) {
		return delivery.backingChange.ReconcileManagedPostgresAdoption(ctx, view, authorization)
	}
	if view.Work.Task.Task.Action == workexecution.ActionUpdate {
		return delivery.reconcileInterruptedPostgresReplication(ctx, view, authorization, readiness)
	}
	if view.Work.Task.Task.Action == workexecution.ActionRollback {
		if readiness.BackingPostgresManagedRollback && readiness.SendInterruptedBackingRecovery != nil {
			fenced, err := delivery.backingChange.PrepareInterruptedManagedPostgresRollbackFencedDelivery(
				ctx,
				view,
				authorization,
			)
			if err != nil {
				return err
			}
			if fenced != nil {
				defer executionplan.ClearManagedPostgresRollbackFencedRecoveryDelivery(fenced)
				return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFencedRecoveryDelivery{
						BackingChangeManagedPostgresRollbackFencedRecoveryDelivery: fenced,
					},
				})
			}
			shutdown, err := delivery.backingChange.PrepareInterruptedManagedPostgresRollbackShutdownTakeover(
				ctx,
				view,
				authorization,
			)
			if err != nil {
				return err
			}
			if shutdown != nil {
				defer executionplan.ClearManagedPostgresRollbackShutdownTakeoverDelivery(shutdown)
				return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackShutdownTakeoverDelivery{
						BackingChangeManagedPostgresRollbackShutdownTakeoverDelivery: shutdown,
					},
				})
			}
			original, err := delivery.backingChange.PrepareInterruptedManagedPostgresRollbackOriginalDelivery(
				ctx,
				view,
				authorization,
			)
			if err != nil {
				return err
			}
			if original != nil {
				defer executionplan.ClearManagedPostgresRollbackOriginalRecoveryDelivery(original)
				return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackOriginalRecoveryDelivery{
						BackingChangeManagedPostgresRollbackOriginalRecoveryDelivery: original,
					},
				})
			}
			started, err := delivery.backingChange.PrepareInterruptedManagedPostgresRollbackStartedDelivery(
				ctx,
				view,
				authorization,
			)
			if err != nil {
				return err
			}
			if started != nil {
				defer executionplan.ClearManagedPostgresRollbackStartedRecoveryDelivery(started)
				return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackStartedRecoveryDelivery{
						BackingChangeManagedPostgresRollbackStartedRecoveryDelivery: started,
					},
				})
			}
			startTakeover, err := delivery.backingChange.PrepareInterruptedManagedPostgresRollbackStartTakeover(
				ctx,
				view,
				authorization,
			)
			if err != nil {
				return err
			}
			if startTakeover != nil {
				defer executionplan.ClearManagedPostgresRollbackStartTakeoverDelivery(startTakeover)
				return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackStartTakeoverDelivery{
						BackingChangeManagedPostgresRollbackStartTakeoverDelivery: startTakeover,
					},
				})
			}
			reverse, err := delivery.backingChange.PrepareInterruptedManagedPostgresRollbackSwitchDelivery(
				ctx,
				view,
				authorization,
			)
			if err != nil {
				return err
			}
			if reverse != nil {
				defer executionplan.ClearManagedPostgresRollbackSwitchRecoveryDelivery(reverse)
				return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchRecoveryDelivery{
						BackingChangeManagedPostgresRollbackSwitchRecoveryDelivery: reverse,
					},
				})
			}
			switchTakeover, err := delivery.backingChange.PrepareInterruptedManagedPostgresRollbackSwitchTakeover(
				ctx,
				view,
				authorization,
			)
			if err != nil {
				return err
			}
			if switchTakeover != nil {
				defer executionplan.ClearManagedPostgresRollbackSwitchTakeoverDelivery(switchTakeover)
				return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackSwitchTakeoverDelivery{
						BackingChangeManagedPostgresRollbackSwitchTakeoverDelivery: switchTakeover,
					},
				})
			}
			recovery, err := delivery.backingChange.PrepareInterruptedManagedPostgresRollbackServingDelivery(
				ctx,
				view,
				authorization,
			)
			if err != nil {
				return err
			}
			if recovery != nil {
				defer executionplan.ClearManagedPostgresRollbackServingRecoveryDelivery(recovery)
				return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackServingRecoveryDelivery{
						BackingChangeManagedPostgresRollbackServingRecoveryDelivery: recovery,
					},
				})
			}
			takeover, err := delivery.backingChange.PrepareInterruptedManagedPostgresRollbackPolicyTakeover(
				ctx,
				view,
				authorization,
			)
			if err != nil {
				return err
			}
			if takeover != nil {
				defer executionplan.ClearManagedPostgresRollbackPolicyTakeoverDelivery(takeover)
				return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackPolicyTakeoverDelivery{
						BackingChangeManagedPostgresRollbackPolicyTakeoverDelivery: takeover,
					},
				})
			}
		}
		return delivery.backingChange.ReconcileInterrupted(ctx, view, authorization)
	}
	if readiness.Staging && readiness.BackingChange && readiness.SendInterruptedBackingRecovery != nil {
		if handled, err := delivery.sendInterruptedBackingRecovery(ctx, view, authorization, readiness); handled ||
			err != nil {
			return err
		}
		if readiness.BackingPostgresOriginalRecovery && view.Checkpoint.Record != nil &&
			view.Checkpoint.Record.Sequence == 7 {
			// A persisted policy receipt can finish the interrupted restore
			// directly while preparing the replacement's delivery.
			view, err = delivery.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
			if err != nil || view.Attempt.Attempt.FinishedAt != nil {
				return err
			}
		}
	}
	return delivery.backingChange.ReconcileInterrupted(ctx, view, authorization)
}

func (delivery *AgentDeliveries) reconcileInterruptedPostgresReplication(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization, readiness AgentReadiness,
) error {
	if readiness.BackingPostgresBridgeRetirement && readiness.SendInterruptedBackingRecovery != nil &&
		canSendPostgresReplicationRecovery(readiness) {
		recovery, err := delivery.backingChange.PrepareInterruptedPostgresBridgeRetirementDelivery(
			ctx,
			view,
			authorization,
		)
		if err != nil {
			return err
		}
		if recovery != nil {
			return readiness.SendInterruptedBackingRecovery(&agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationBridgeRetirementDelivery{
					BackingChangePostgresReplicationBridgeRetirementDelivery: recovery,
				},
			})
		}
	}
	// Replication has its own live source and staged standby. Archive
	// restore recovery cannot infer what these effects did.
	return delivery.backingChange.ReconcileInterrupted(ctx, view, authorization)
}

func canSendPostgresReplicationRecovery(readiness AgentReadiness) bool {
	return readiness.CanSendPostgresReplicationRecovery == nil || readiness.CanSendPostgresReplicationRecovery()
}

func (delivery *AgentDeliveries) retryInterruptedPostgresReplication(ctx context.Context,
	authorization agentregistration.WorkAuthorization, readiness AgentReadiness,
) ([]Issue, error) {
	interrupted, err := delivery.queue.InterruptedReadyPostgresReplicationDeliveries(ctx, authorization.Identity())
	if err != nil {
		return nil, err
	}
	var issues []Issue
	now := time.Now().UTC()
	for _, prior := range interrupted {
		if !canSendPostgresReplicationRecovery(readiness) {
			break
		}
		attempt := prior.Attempt.Attempt
		if attempt.StartedAt == nil || now.Before(attempt.Deadline) {
			continue
		}
		view, err := delivery.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
		// The final serving checkpoint needs another delivery when the old
		// attempt or restart-policy grant expires, and settlement after readback.
		if err == nil && view.ActiveAttempt && view.Attempt.Attempt.FinishedAt == nil &&
			view.Work.Task.Task.Action == workexecution.ActionUpdate && view.Checkpoint.Record != nil &&
			view.Checkpoint.Record.Sequence == 12 {
			err = delivery.reconcileInterruptedPostgresReplication(ctx, view, authorization, readiness)
		}
		if err != nil {
			issues = append(issues, Issue{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, Err: err})
		}
	}
	return issues, nil
}

func (delivery *AgentDeliveries) sendInterruptedBackingRecovery(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization, readiness AgentReadiness,
) (bool, error) {
	send := readiness.SendInterruptedBackingRecovery
	if handled, err := delivery.sendInterruptedLogicalPostgres(ctx, view, authorization, readiness); handled ||
		err != nil {
		return handled, err
	}
	if handled, err := delivery.sendInterruptedDirectPostgres(ctx, view, authorization, readiness); handled ||
		err != nil {
		return handled, err
	}
	if handled, err := delivery.sendInterruptedMySQLReadback(ctx, view, authorization, readiness); handled ||
		err != nil {
		return handled, err
	}
	if readiness.BackingPostgresManaged && readiness.BackingPostgresManagedFenceRecovery {
		fence, err := delivery.backingChange.PrepareInterruptedManagedPostgresFenceDelivery(ctx, view, authorization)
		if err != nil {
			return false, err
		}
		if fence != nil {
			defer executionplan.ClearInterruptedManagedPostgresFenceDelivery(fence)
			return true, send(
				&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresFenceInterruptedDelivery{
						BackingChangeManagedPostgresFenceInterruptedDelivery: fence,
					},
				},
			)
		}
	}
	if readiness.BackingPostgresManaged {
		start, err := delivery.backingChange.PrepareInterruptedManagedPostgresStartDelivery(ctx, view, authorization)
		if err != nil {
			return false, err
		}
		if start != nil {
			defer executionplan.ClearInterruptedManagedPostgresStartDelivery(start)
			return true, send(
				&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresStartInterruptedDelivery{
						BackingChangeManagedPostgresStartInterruptedDelivery: start,
					},
				},
			)
		}
		original, err := delivery.backingChange.PrepareManagedPostgresOriginalRecoveryDelivery(ctx, view, authorization)
		if err != nil {
			return false, err
		}
		if original != nil {
			defer executionplan.ClearManagedPostgresOriginalDelivery(original)
			return true, send(
				&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresOriginalDelivery{
						BackingChangeManagedPostgresOriginalDelivery: original,
					},
				},
			)
		}
		restart, err := delivery.backingChange.PrepareInterruptedManagedPostgresRestartDelivery(
			ctx,
			view,
			authorization,
		)
		if err != nil {
			return false, err
		}
		if restart != nil {
			defer executionplan.ClearManagedPostgresRestartDelivery(restart)
			return true, send(
				&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRestartDelivery{
						BackingChangeManagedPostgresRestartDelivery: restart,
					},
				},
			)
		}
		endpoint, err := delivery.backingChange.PrepareInterruptedManagedEndpointDelivery(ctx, view, authorization)
		if err != nil {
			return false, err
		}
		if endpoint != nil {
			defer executionplan.ClearInterruptedManagedEndpointDelivery(endpoint)
			return true, send(
				&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangeManagedEndpointInterruptedDelivery{
						BackingChangeManagedEndpointInterruptedDelivery: endpoint,
					},
				},
			)
		}
	}
	if readiness.BackingPostgresOriginalRecovery {
		original, err := delivery.backingChange.PrepareInterruptedOriginalRecoveryDelivery(ctx, view, authorization)
		if err != nil {
			return false, err
		}
		if original != nil {
			defer executionplan.ClearInterruptedPostgresOriginalRecoveryDelivery(original)
			return true, send(
				&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangePostgresOriginalRecoveryDelivery{
						BackingChangePostgresOriginalRecoveryDelivery: original,
					},
				},
			)
		}
	}
	if readiness.BackingPostgresStoppedCleanup {
		stopped, err := delivery.backingChange.PrepareInterruptedStoppedDelivery(
			ctx,
			view,
			authorization,
			readiness.BackingPostgresRecoveredAdoption,
			readiness.BackingPostgresManaged && readiness.BackingPostgresManagedPrivateCleanup,
		)
		if err != nil {
			return false, err
		}
		if stopped != nil {
			defer executionplan.ClearInterruptedPostgresStoppedCleanupDelivery(stopped)
			return true, send(
				&agentpb.ControllerMessage{
					Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedStoppedCleanupDelivery{
						BackingChangePostgresInterruptedStoppedCleanupDelivery: stopped,
					},
				},
			)
		}
	}
	cleanup, err := delivery.backingChange.PrepareInterruptedCandidateDelivery(ctx, view, authorization,
		readiness.BackingPostgresManaged && readiness.BackingPostgresManagedPrivateCleanup)
	if err != nil {
		return false, err
	}
	if cleanup != nil {
		defer executionplan.ClearInterruptedPostgresCandidateCleanupDelivery(cleanup)
		return true, send(
			&agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedCandidateCleanupDelivery{
					BackingChangePostgresInterruptedCandidateCleanupDelivery: cleanup,
				},
			},
		)
	}
	dormant, err := delivery.backingChange.PrepareInterruptedDormantDelivery(
		ctx,
		view,
		authorization,
		readiness.BackingPostgresManaged,
	)
	if err != nil {
		return false, err
	}
	if dormant != nil {
		defer executionplan.ClearInterruptedAdoptedPostgresCleanupDelivery(dormant)
		return true, send(
			&agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedAdoptedCleanupDelivery{
					BackingChangePostgresInterruptedAdoptedCleanupDelivery: dormant,
				},
			},
		)
	}
	serving, err := delivery.backingChange.PrepareInterruptedServingDelivery(ctx, view, authorization,
		readiness.BackingPostgresConnected, readiness.BackingPostgresManaged)
	if err != nil || serving == nil {
		return false, err
	}
	defer executionplan.ClearInterruptedPostgresServingDelivery(serving)
	return true, send(
		&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedServingDelivery{
			BackingChangePostgresInterruptedServingDelivery: serving,
		}},
	)
}
