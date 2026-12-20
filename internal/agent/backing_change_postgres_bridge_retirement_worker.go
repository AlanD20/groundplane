package agent

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func invalidInterruptedPostgresBridgeRetirement() error {
	return errs.New(errs.KindStateConflict, "interrupted PostgreSQL bridge retirement lacks its exact authority")
}

func (workers *executionWorkers) submitInterruptedPostgresBridgeRetirement(
	delivery *agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, available int, logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil ||
		environmentpath.ValidateRoot(session.volumeRoot) != nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	scope, err := executionplan.OpenPostgresReplicationBridgeRetirementDelivery(delivery, workers.identity)
	if err != nil {
		return err
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		if !proto.Equal(active.interruptedPostgresBridge, delivery) &&
			!followsActivePostgresBridgeAttachObservation(active.interruptedPostgresBridge, delivery, scope) {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(forward.TaskID) {
		return errs.New(errs.KindStateConflict, "Agent execution capacity is exhausted")
	}
	execution, err := workers.ownership.Begin(forward)
	if err != nil {
		return err
	}
	job := proto.CloneOf(delivery)
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward, interruptedPostgresBridge: job}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		timeout := 60 * time.Second
		if start := interruptedReplicationServingStart(scope); start != nil &&
			(start.VerifyServing != nil || start.OriginalRetirement != nil) {
			timeout = interruptedPostgresServingTimeout
		}
		if seed := scope.SeedRecovery; seed != nil && seed.StageSlotAbsenceRevision != 0 {
			timeout += backingchange.PostgresReplicationAdmittedSeedStageRetirementWindow
		}
		ctx, cancel := context.WithTimeout(workers.executionContext(forward), timeout)
		defer cancel()
		err := workers.runInterruptedPostgresBridgeRetirement(ctx, session, scope, job.GetScope())
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted PostgreSQL bridge retirement requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) runInterruptedPostgresBridgeRetirement(
	ctx context.Context,
	session *backingChangeSession,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	review, source := scope.Review, scope.Review.Source
	pinned, err := source.Reference(scope.Plan.PriorRuntime.ID)
	if err != nil {
		return err
	}
	slot := composehelper.PostgresReplicationSlotInput{Attempt: scope.Forward, Plan: scope.Plan, Cutover: scope.Cutover,
		VolumeRoot: session.volumeRoot, SlotNonce: review.SlotNonce, MaximumRetainedWALBytes: review.MaximumRetainedWALBytes,
		Source: composehelper.PostgresReplicationRuntime{Generation: pinned, Target: source.Target,
			Data: composehelper.PostgresDataIdentity{
				Device: source.Storage.Device,
				Inode:  source.Storage.Inode,
			}, ConfigHash: source.ConfigHash},
	}
	if scope.WriterFenceRecovery != nil {
		return workers.recoverInterruptedPostgresWriterFence(ctx, session, slot, scope, wire)
	}
	if protected := scope.ProtectedSourceRecovery; protected != nil {
		if protected.Standby != nil {
			if protected.Standby.Removal != nil {
				if protected.Standby.Removal.Access != nil {
					return workers.retireInterruptedPostgresReplicationStandbyAccess(ctx, session, slot, scope, wire)
				}
				return workers.removeInterruptedPostgresReplicationStandby(ctx, session, slot, scope, wire)
			}
			if protected.Standby.Stop != nil {
				return workers.stopInterruptedPostgresReplicationStandby(ctx, session, slot, scope, wire)
			}
			return workers.observeInterruptedPostgresReplicationStandby(ctx, session, slot, scope, wire)
		}
		if protected.SQLRecovery != nil {
			if protected.SQLRecovery.Reload != nil {
				if protected.SQLRecovery.Reload.RoleRetirement != nil {
					if protected.SQLRecovery.Reload.RoleRetirement.TLSRetirement != nil {
						if protected.SQLRecovery.Reload.RoleRetirement.TLSRetirement.Recovery != nil {
							return workers.recoverInterruptedPostgresReplicationProtectedSourceTLSRetirement(
								ctx,
								session,
								slot,
								scope,
								wire,
							)
						}
						return workers.retireInterruptedPostgresReplicationProtectedSourceTLS(
							ctx,
							session,
							slot,
							scope,
							wire,
						)
					}
					if protected.SQLRecovery.Reload.RoleRetirement.Recovery != nil {
						return workers.recoverInterruptedPostgresReplicationProtectedSourceRoleRetirement(
							ctx,
							session,
							slot,
							scope,
							wire,
						)
					}
					return workers.retireInterruptedPostgresReplicationProtectedSourceRole(
						ctx,
						session,
						slot,
						scope,
						wire,
					)
				}
				if protected.SQLRecovery.Reload.Recovery != nil {
					return workers.recoverInterruptedPostgresReplicationProtectedSourceReload(
						ctx,
						session,
						slot,
						scope,
						wire,
					)
				}
				return workers.reloadInterruptedPostgresReplicationProtectedSource(ctx, session, slot, scope, wire)
			}
			return workers.observeInterruptedPostgresReplicationProtectedSourceSQL(ctx, session, slot, scope, wire)
		}
		if protected.FileUndo != nil {
			if protected.FileUndo.Continuation != nil {
				return workers.continueInterruptedPostgresReplicationProtectedSourceFiles(
					ctx,
					session,
					slot,
					scope,
					wire,
				)
			}
			return workers.undoInterruptedPostgresReplicationProtectedSourceFiles(ctx, session, slot, scope, wire)
		}
		observed, err := workers.observeInterruptedPostgresReplicationProtectedSource(ctx, session, slot, scope)
		if err != nil {
			return err
		}
		request, err := executionplan.EncodePostgresReplicationProtectedSourceRecoveryRequest(wire, observed)
		if err != nil {
			return err
		}
		result, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
		if err != nil {
			return err
		}
		if result.ProtectedSourceObservation == nil || *result.ProtectedSourceObservation != observed ||
			result.Revision <= max(protected.Install.Revision, protected.SourceReceiptRevision) {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		return nil
	}
	if wal := scope.WALRecovery; wal != nil {
		return workers.observeInterruptedPostgresReplicationWAL(ctx, session, slot, *wal, wire, scope.Replacement)
	}
	bridge := review.Bridge
	spec := composehelper.PostgresReplicationPrivateBridgeSpec{Scope: slot, Network: bridge.Network,
		Subnet: bridge.Subnet, Gateway: bridge.Gateway, SourceAddress: bridge.SourceAddress, StandbyAddress: bridge.StandbyAddress}
	commands := composehelper.PostgresAgentDockerRunner(session.rollback)
	if scope.CreatedRevision == 0 {
		created, err := workers.recoverInterruptedPostgresBridgeCreation(
			ctx,
			session.native,
			commands,
			spec,
			scope,
			wire,
		)
		if err != nil {
			return err
		}
		scope.Created, scope.CreatedRevision = *created.Created, created.Revision
		delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(scope)
		if err != nil {
			return err
		}
		wire = delivery.GetScope()
	}
	input := composehelper.PostgresReplicationPrivateBridgeRetirementInput{
		Spec:        spec,
		CreateGrant: nativePostgresPhysicalBridgeGrant(scope.Create),
		Created: composehelper.PostgresReplicationCreatedPrivateBridge(
			scope.Created,
		), CreatedReceiptRevision: scope.CreatedRevision,
		Actor: scope.Replacement,
		ConfirmClaim: func(ctx context.Context, forward workexecution.Attempt, actor workexecution.Identity) error {
			if !workexecution.SameAssignment(forward, scope.Forward) || actor != workers.identity {
				return invalidInterruptedPostgresBridgeRetirement()
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return workers.ownership.Check()
		},
	}
	if scope.SeedRecovery != nil {
		return observeInterruptedPostgresReplicationSeed(
			ctx,
			session.native,
			session.rollback,
			scope,
			wire,
			session.volumeRoot,
			input.ConfirmClaim,
		)
	}
	if scope.SeedHelperSlotReceiptEvidence != (workexecution.Input{}) {
		return retireInterruptedPostgresReplicationSeedHelper(
			ctx,
			session.native,
			session.rollback,
			scope,
			wire,
			session.volumeRoot,
			input.ConfirmClaim,
		)
	}
	if scope.SeedStageSlotAbsenceRevision != 0 {
		return retireInterruptedPostgresReplicationSeedStage(
			ctx,
			session.native,
			scope,
			wire,
			session.volumeRoot,
			input.ConfirmClaim,
		)
	}
	if recovery := scope.AttachRecovery; recovery != nil {
		attach := composehelper.PostgresReplicationBridgeAttachRecoveryInput{
			PostgresReplicationPrivateBridgeRetirementInput: input,
			AttachGrant: nativePostgresPhysicalBridgeGrant(recovery.Attach),
			Attached:    recovery.Attached, AttachedReceiptRevision: recovery.AttachedRevision,
		}
		if scope.SlotRetirement != nil {
			return retireInterruptedPostgresReplicationSlot(ctx, session.native, commands, attach, scope, wire)
		}
		if scope.SlotRecovery != nil {
			return observeInterruptedPostgresReplicationSlot(ctx, session.native, commands, attach, scope, wire)
		}
		if scope.DetachRecovery != nil {
			return detachInterruptedPostgresBridge(ctx, session.native, commands, attach, scope, wire)
		}
		return observeInterruptedPostgresBridgeAttach(ctx, session.native, commands, attach, scope, wire)
	}
	exchange := func(ctx context.Context, preflight *backingchange.PostgresReplicationPrivateBridgeRetirementPreflight,
		observed *backingchange.PostgresReplicationPrivateBridgeRetirementObservation,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		request, err := executionplan.EncodePostgresReplicationBridgeRetirementRequest(wire, preflight, observed)
		if err != nil {
			return executionplan.PostgresReplicationBridgeRetirementResult{}, err
		}
		return session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	}
	observed, err := composehelper.RetirePostgresReplicationPrivateBridge(ctx, commands,
		input, func(ctx context.Context, preflight *backingchange.PostgresReplicationPrivateBridgeRetirementPreflight) (
			backingchange.PostgresReplicationPrivateBridgeRetirementGrant, error,
		) {
			result, err := exchange(ctx, preflight, nil)
			if err != nil || result.Grant == nil {
				return backingchange.PostgresReplicationPrivateBridgeRetirementGrant{}, err
			}
			return *result.Grant, nil
		})
	if err != nil {
		return err
	}
	_, err = exchange(ctx, nil, &observed)
	return err
}

// This result records custody only. The worker publishes no terminal status,
// so the Controller retains the original Work claim for a later cleanup grant.
func observeInterruptedPostgresBridgeAttach(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	input composehelper.PostgresReplicationBridgeAttachRecoveryInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	observed, err := composehelper.ObserveInterruptedPostgresReplicationBridgeAttach(ctx, commands, input)
	if err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationBridgeAttachObservationRequest(wire, observed)
	if err != nil {
		return err
	}
	result, err := exchange.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	if result.AttachObservation == nil || *result.AttachObservation != observed {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func observeInterruptedPostgresReplicationSlot(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	attach composehelper.PostgresReplicationBridgeAttachRecoveryInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	observed, err := composehelper.ObserveInterruptedPostgresReplicationSlot(
		ctx,
		commands,
		composehelper.PostgresReplicationSlotRecoveryInput{
			PostgresReplicationBridgeAttachRecoveryInput: attach, Slot: *scope.SlotRecovery,
		},
	)
	if err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationSlotRecoveryObservationRequest(wire, observed)
	if err != nil {
		return err
	}
	result, err := exchange.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	if result.SlotObservation == nil || *result.SlotObservation != observed {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func retireInterruptedPostgresReplicationSlot(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	attach composehelper.PostgresReplicationBridgeAttachRecoveryInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	recovered := scope.SlotRetirement
	input := composehelper.PostgresReplicationSlotRetirementInput{
		PostgresReplicationSlotRecoveryInput: composehelper.PostgresReplicationSlotRecoveryInput{
			PostgresReplicationBridgeAttachRecoveryInput: attach, Slot: *scope.SlotRecovery,
		},
		Observed: recovered.Observed, ObservationRevision: recovered.Revision,
	}
	update := func(ctx context.Context, before *backingchange.PostgresReplicationSlotRetirementPreflight,
		retired *backingchange.PostgresReplicationSlotRetired,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		request, err := executionplan.EncodePostgresReplicationSlotRetirementRequest(wire, before, retired)
		if err != nil {
			return executionplan.PostgresReplicationBridgeRetirementResult{}, err
		}
		return exchange.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	}
	retired, err := composehelper.RetireInterruptedPostgresReplicationSlot(
		ctx,
		commands,
		input,
		func(ctx context.Context, before *backingchange.PostgresReplicationSlotRetirementPreflight) (backingchange.PostgresReplicationSlotRetirementGrant, error) {
			var zero backingchange.PostgresReplicationSlotRetirementGrant
			result, err := update(ctx, before, nil)
			if err != nil {
				return zero, err
			}
			if result.SlotRetirementGrant == nil {
				if before != nil || result != (executionplan.PostgresReplicationBridgeRetirementResult{}) {
					return zero, invalidInterruptedPostgresBridgeRetirement()
				}
				return zero, nil
			}
			return *result.SlotRetirementGrant, nil
		},
	)
	if err != nil {
		return err
	}
	result, err := update(ctx, nil, &retired)
	if err != nil {
		return err
	}
	if result.SlotRetired == nil || *result.SlotRetired != retired || result.Revision <= retired.GrantRevision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func detachInterruptedPostgresBridge(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	attach composehelper.PostgresReplicationBridgeAttachRecoveryInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	recovered := scope.DetachRecovery
	input := composehelper.PostgresReplicationBridgeDetachInput{PostgresReplicationBridgeAttachRecoveryInput: attach,
		Observed: recovered.Observed, ObservationRevision: recovered.Revision}
	update := func(ctx context.Context, before *backingchange.PostgresReplicationBridgeDetachPreflight,
		detached *backingchange.PostgresReplicationBridgeDetached,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		request, err := executionplan.EncodePostgresReplicationBridgeDetachRequest(wire, before, detached)
		if err != nil {
			return executionplan.PostgresReplicationBridgeRetirementResult{}, err
		}
		return exchange.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	}
	detached, err := composehelper.DetachInterruptedPostgresReplicationBridge(
		ctx,
		commands,
		input,
		func(ctx context.Context, before *backingchange.PostgresReplicationBridgeDetachPreflight) (backingchange.PostgresReplicationBridgeDetachGrant, error) {
			var zero backingchange.PostgresReplicationBridgeDetachGrant
			result, err := update(ctx, before, nil)
			if err != nil {
				return zero, err
			}
			if result.DetachGrant == nil {
				if before != nil || result != (executionplan.PostgresReplicationBridgeRetirementResult{}) {
					return zero, invalidInterruptedPostgresBridgeRetirement()
				}
				return zero, nil
			}
			return *result.DetachGrant, nil
		},
	)
	if err != nil {
		return err
	}
	result, err := update(ctx, nil, &detached)
	if err != nil {
		return err
	}
	if result.Detached == nil || *result.Detached != detached || result.Revision <= detached.GrantRevision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func (workers *executionWorkers) recoverInterruptedPostgresBridgeCreation(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	spec composehelper.PostgresReplicationPrivateBridgeSpec,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
	var zero executionplan.PostgresReplicationBridgeRetirementResult
	if exchange.journal == nil {
		return zero, invalidInterruptedPostgresBridgeRetirement()
	}
	if err := workers.ownership.Check(); err != nil {
		return zero, err
	}
	custody, retained, err := exchange.journal.ReadPostgresReplicationBridgeCustody(ctx, scope.Forward)
	if err != nil {
		return zero, err
	}
	grant := scope.Create
	grant.Replay = false
	if !retained || custody.NetworkID == "" || custody.VerifyCandidateRevision != scope.VerifyCandidateRevision ||
		custody.Grant != grant {
		return zero, invalidInterruptedPostgresBridgeRetirement()
	}
	observed, err := composehelper.RecoverCreatedPostgresReplicationPrivateBridge(ctx, commands, spec,
		nativePostgresPhysicalBridgeGrant(scope.Create), custody.NetworkID)
	if err != nil {
		return zero, err
	}
	request, err := executionplan.EncodePostgresReplicationBridgeRetirementCreatedRequest(
		wire,
		backingchange.PostgresReplicationCreatedPrivateBridge(observed),
	)
	if err != nil {
		return zero, err
	}
	result, err := exchange.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err == nil && result.Created == nil {
		err = invalidInterruptedPostgresBridgeRetirement()
	}
	return result, err
}

func (exchange *nativeExchange) requestPostgresBridgeRetirement(ctx context.Context,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, replacement workexecution.Identity,
) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
	var zero executionplan.PostgresReplicationBridgeRetirementResult
	route, err := executionplan.PostgresReplicationBridgeRetirementRoute(request)
	if err != nil {
		return zero, err
	}
	reply, err := exchange.request(ctx, &agentpb.AgentMessage{
		Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationBridgeRetirementRequest{
			BackingChangePostgresReplicationBridgeRetirementRequest: request,
		},
	}, request.GetScope().GetForward(), executionplan.PostgresReplicationBridgeRetirementExchangeKind, route)
	if err != nil {
		return zero, err
	}
	wire := reply.GetBackingChangePostgresReplicationBridgeRetirementReply()
	defer executionplan.ClearInterruptedPostgresServingInput(wire)
	result, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(wire, request, replacement)
	if result.ServingRuntimeInput != nil {
		result.ServingRuntimeInput = proto.CloneOf(result.ServingRuntimeInput)
	}
	return result, err
}
