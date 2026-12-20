package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInterruptedPostgresWriterFenceDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationWriterFence(
		ctx, ref, revision, actor, now, owner.readInterruptedPostgresReplicationWriterFenceAuthority,
	)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.IsolationRevision == 0 && scope.RecoveryObservationRevision != 0 &&
		scope.RecoveryObservation.State == backingchange.PostgresReplicationWriterIsolated {
		sealed, err := owner.changes.SealInterruptedPostgresReplicationWriterIsolation(
			ctx, ref, revision, actor, now, owner.readInterruptedPostgresReplicationWriterFenceAuthority, session,
		)
		if err != nil {
			return nil, err
		}
		scope, err = owner.changes.ReadInterruptedPostgresReplicationWriterFence(
			ctx, ref, sealed, actor, now, owner.readInterruptedPostgresReplicationWriterFenceAuthority,
		)
		if err != nil {
			return nil, err
		}
	}
	if scope.RecoveryObservationRevision != 0 {
		if scope.Grant.Revision == 0 &&
			scope.RecoveryObservation.State == backingchange.PostgresReplicationWriterAttached {
			if err := owner.changes.ConfirmInterruptedPostgresReplicationWriterFenceAttachedDelivery(ctx, scope, session); err != nil {
				return nil, err
			}
			return encodeInterruptedPostgresWriterFenceAttachedDelivery(scope)
		}
		if scope.IsolationRevision == 0 && scope.DisconnectContinuation == nil &&
			canRetryInterruptedPostgresWriterDisconnect(scope) {
			if err := owner.changes.ConfirmInterruptedPostgresReplicationWriterDisconnectContinuationDelivery(ctx, scope, session); err != nil {
				return nil, err
			}
			return encodeInterruptedPostgresWriterDisconnectRetryDelivery(scope)
		}
		if scope.IsolationRevision == 0 ||
			scope.RecoveryObservation.State != backingchange.PostgresReplicationWriterIsolated {
			return nil, nil
		}
		if _, drainedRevision, _ := scope.DrainedWriterObservation(); drainedRevision == 0 {
			if scope.RecoveryDrainGrant != nil && now.Before(scope.RecoveryDrainGrant.ExpiresAt) {
				return nil, nil
			}
			if err := owner.changes.ConfirmInterruptedPostgresReplicationWriterRecoveryDrainDelivery(ctx, scope, session); err != nil {
				return nil, err
			}
			var priorRevision int64
			if scope.RecoveryDrainGrant != nil {
				priorRevision = scope.RecoveryDrainGrant.Revision
			}
			return encodeInterruptedPostgresWriterRecoveryDrainDelivery(scope, priorRevision)
		}
		if scope.RecoveryDrainGrant != nil && now.Before(scope.RecoveryDrainGrant.ExpiresAt) {
			return nil, nil
		}
		if err := owner.changes.ConfirmInterruptedPostgresReplicationCutoffDelivery(ctx, scope, session); err != nil {
			return nil, err
		}
		return encodeInterruptedPostgresWriterFenceDelivery(scope, true)
	}
	if scope.IsolationRevision == 0 && scope.DisconnectContinuation != nil &&
		now.Before(scope.DisconnectContinuation.ExpiresAt) {
		return nil, nil
	}
	if scope.IsolationRevision == 0 && scope.Grant.Recovery.Actor != (workexecution.Identity{}) &&
		now.Before(scope.Grant.ExpiresAt) {
		return nil, nil
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationWriterFenceRecoveryDelivery(ctx, scope, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresWriterFenceDelivery(scope, false)
}

func encodeInterruptedPostgresWriterFenceDelivery(
	scope native.InterruptedPostgresReplicationWriterFence,
	captureCutoff bool,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresWriterFenceScope(scope)
	if captureCutoff {
		observed, revision, evidence := scope.DrainedWriterObservation()
		wire.WriterFenceRecovery.Cutoff = &executionplan.PostgresReplicationWriterFenceCutoffScope{
			Observation: observed, Revision: revision, Evidence: evidence,
		}
		if scope.RecoveryDrainReceipt != nil {
			wire.WriterFenceRecovery.DrainRecovery = &executionplan.PostgresReplicationWriterRecoveryDrainScope{
				Baseline: interruptedPostgresWriterRecoveryDrainBaseline(scope),
				Grant:    scope.RecoveryDrainGrant, GrantEvidence: scope.RecoveryDrainGrantEvidence, Receipt: scope.RecoveryDrainReceipt,
			}
		}
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func interruptedPostgresWriterFenceScope(
	scope native.InterruptedPostgresReplicationWriterFence,
) executionplan.PostgresReplicationBridgeRetirementScope {
	verified := scope.Standby.Standby
	recovery := &executionplan.PostgresReplicationWriterFenceRecovery{
		Verified: verified, SlotReceipt: scope.SlotReceipt, SlotRevision: scope.SlotReceiptRevision,
		SlotEvidence: scope.SlotReceiptEvidence, Seed: scope.SeedReceipt, StandbyCreate: scope.StandbyCreate, TLS: scope.TLS,
		FenceEvidence: scope.FenceEvidence, Grant: scope.Grant, GrantEvidence: scope.GrantEvidence,
		Isolation: scope.Isolation, IsolationRevision: scope.IsolationRevision, IsolationEvidence: scope.IsolationEvidence,
		DrainGrant: scope.DrainGrant, DrainEvidence: scope.DrainGrantEvidence,
		Drain: scope.Drain, DrainRevision: scope.DrainRevision, DrainedEvidence: scope.DrainEvidence,
	}
	if scope.Grant.Revision == 0 {
		recovery.Intent = scope.Intent
	}
	return executionplan.PostgresReplicationBridgeRetirementScope{
		Forward: scope.Forward, Replacement: scope.Replacement, Plan: scope.Plan, Cutover: scope.Cutover,
		VerifyCandidateRevision: verified.VerifyCandidateRevision,
		Review: executionplan.PostgresRuntimeChangeReview{
			Source: scope.SlotReview.Source, Bridge: scope.BridgeReview,
			SlotNonce: scope.SlotReview.AllocationNonce, MaximumRetainedWALBytes: scope.SlotReview.MaximumRetainedWALBytes,
			SeedTools: scope.SlotReview.SeedTools,
		},
		WriterFenceRecovery: recovery,
	}
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresWriterFence(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, observed, err := executionplan.DecodePostgresReplicationWriterFenceRecoveryObservationRequest(
		request,
		actor,
	)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationWriterFence(
		ctx, ref, revision, actor, now, owner.readInterruptedPostgresReplicationWriterFenceAuthority,
	)
	if err != nil {
		return nil, err
	}
	if observed.IsolationRevision == 0 && scope.Isolation.Recovery.Actor == actor {
		beforeSeal := scope
		beforeSeal.Isolation = backingchange.PostgresReplicationWriterFenceObservation{}
		beforeSeal.IsolationRevision = 0
		beforeSeal.IsolationEvidence = workexecution.Input{}
		delivery, err := encodeInterruptedPostgresWriterFenceDelivery(beforeSeal, false)
		if err != nil {
			return nil, err
		}
		if !proto.Equal(delivery.GetScope(), request.GetScope()) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted writer fence scope changed")
		}
		prepared, err := owner.changes.ReplayInterruptedPostgresReplicationWriterIsolationObservation(
			ctx,
			ref,
			revision,
			actor,
			observed,
			now,
			owner.readInterruptedPostgresReplicationWriterFenceAuthority,
			session,
		)
		if err != nil {
			return nil, err
		}
		return encodeInterruptedPostgresWriterObservationReply(request, prepared, prepared.ReplayRevision)
	}
	delivery, err := encodeInterruptedPostgresWriterFenceDelivery(scope, false)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted writer fence scope changed")
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		ref,
		revision,
		actor,
		observed,
		now,
		owner.readInterruptedPostgresReplicationWriterFenceAuthority,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.changes.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		prepared,
		session,
	)
	if err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresWriterObservationReply(request, prepared, committed)
}

func encodeInterruptedPostgresWriterObservationReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	prepared native.PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation,
	committed int64,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			WriterFenceRecoveryObservation: &prepared.Observation, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
