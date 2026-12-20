package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInterruptedPostgresSlotRecoveryDelivery(
	ctx context.Context,
	ref native.AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationSlot(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return owner.prepareInterruptedPostgresSeedObservationDelivery(ctx, ref, revision, actor, session, now)
	}
	if err != nil || scope.SeedStageRetiredRevision > 0 {
		return nil, err
	}
	if scope.AdmittedSeed && scope.SlotAbsenceRevision != 0 {
		return owner.prepareInterruptedPostgresAdmittedSeedStageDelivery(ctx, ref, revision, actor, session, now)
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	if scope.ReceiptRevision > 0 && scope.SeedHelperRetiredRevision == 0 {
		return encodeInterruptedPostgresSeedHelperRetirement(scope, actor)
	}
	if scope.SlotAbsenceRevision > 0 {
		return encodeInterruptedPostgresSeedStageRetirement(scope, actor)
	}
	return encodeInterruptedPostgresSlotRecovery(scope, actor, scope.ObservationRevision > 0)
}

func encodeInterruptedPostgresSlotRecovery(
	scope native.InterruptedPostgresReplicationSlot,
	actor workexecution.Identity,
	retirement bool,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresSlotRecoveryScope(scope, actor)
	if retirement {
		wire.SlotRetirement = &executionplan.PostgresReplicationSlotRetirementRecovery{Observed: scope.Observation,
			Revision: scope.ObservationRevision}
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func interruptedPostgresSlotRecoveryScope(scope native.InterruptedPostgresReplicationSlot, actor workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresBridgeRetirementScope(scope.PostgresReplicationBridgeRetirement, actor)
	wire.AttachRecovery = &executionplan.PostgresReplicationBridgeAttachRecovery{
		Attach:           scope.Attach,
		Attached:         scope.Attached,
		AttachedRevision: scope.AttachedRevision,
	}
	wire.ProtectedSourceTLSRetiredRevision = scope.ProtectedSourceTLSRetiredRevision
	wire.ProtectedSourceTLSRetiredEvidence = scope.ProtectedSourceTLSRetiredEvidence
	wire.SlotRecovery = &scope.PostgresReplicationSlotRecovery
	wire.SeedHelperRetiredRevision = scope.SeedHelperRetiredRevision
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresSlotRecovery(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, observed, err := executionplan.DecodePostgresReplicationSlotRecoveryObservationRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationSlot(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresSlotRecovery(scope, actor, false)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted slot recovery scope changed")
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationSlotObservation(
		ctx,
		ref,
		revision,
		actor,
		observed,
		now,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
		ctx, ref, actor,
		prepared.Change,
		session,
		max(scope.Grant.Revision, scope.ReceiptRevision),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			SlotObservation: &prepared.Observation, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
