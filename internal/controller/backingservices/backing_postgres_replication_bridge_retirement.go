package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PrepareInterruptedPostgresBridgeRetirementDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionUpdate || view.Checkpoint.Record == nil {
		return nil, nil
	}
	sequence := view.Checkpoint.Record.Sequence
	if sequence != 1 && (sequence < 3 || sequence > 12) {
		return nil, nil
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	ref, revision, actor := backingChangeAttemptRef(
		view.Attempt.Attempt,
	), view.Work.ReadRevision, authorization.Identity()
	now := time.Now().UTC()
	switch sequence {
	case 3:
		return owner.prepareInterruptedPostgresWriterFenceDelivery(ctx, ref, revision, actor, session, now)
	case 4, 5:
		return owner.prepareInterruptedPostgresVerifyFinalDataDelivery(ctx, ref, revision, actor, session, now)
	case 6:
		return owner.prepareInterruptedPostgresBeforeEnableDelivery(ctx, ref, revision, actor, session, now)
	case 8, 9:
		snapshot, err := owner.changes.Read(ctx, ref, revision)
		if err != nil {
			return nil, err
		}
		if snapshot.Plan.Mode == change.Managed {
			return owner.prepareInterruptedPostgresManagedReplicationEndpointDelivery(
				ctx,
				ref,
				revision,
				actor,
				session,
				now,
			)
		}
		return owner.prepareInterruptedPostgresDirectEndpointDelivery(ctx, ref, revision, actor, session, now)
	case 10, 11:
		return owner.prepareInterruptedPostgresReplicationVerifyServingDelivery(ctx, ref, revision, actor, session, now)
	case 12:
		delivery, err := owner.prepareInterruptedPostgresReplicationOriginalRetirementDelivery(
			ctx,
			ref,
			revision,
			actor,
			session,
			now,
		)
		if err != nil || delivery != nil {
			return delivery, err
		}
		return owner.prepareInterruptedPostgresReplicationReplacementRestartDelivery(
			ctx,
			ref,
			revision,
			actor,
			session,
			now,
		)
	case 7:
		delivery, err := owner.prepareInterruptedPostgresServingStartDelivery(ctx, ref, revision, actor, session, now)
		if err != nil || delivery != nil {
			return delivery, err
		}
		delivery, err = owner.prepareInterruptedPostgresServingCreateDelivery(ctx, ref, revision, actor, session, now)
		if err != nil || delivery != nil {
			return delivery, err
		}
		delivery, err = owner.prepareInterruptedPostgresStorageTransferDelivery(
			ctx,
			ref,
			revision,
			actor,
			session,
			now,
		)
		if err != nil || delivery != nil {
			return delivery, err
		}
		delivery, err = owner.prepareInterruptedPostgresPrivateShutdownDelivery(
			ctx,
			ref,
			revision,
			actor,
			session,
			now,
		)
		if err != nil || delivery != nil {
			return delivery, err
		}
		return owner.prepareInterruptedPostgresPrivatePromotionDelivery(ctx, ref, revision, actor, session, now)
	}
	undo, undoErr := owner.changes.ReadInterruptedPostgresReplicationWALUndo(ctx, ref, revision, actor, now)
	if undoErr == nil {
		if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: undo.Conditions}, session, 0, 0); err != nil {
			return nil, err
		}
		return encodeInterruptedPostgresWALUndoDelivery(undo)
	}
	if kind, _ := errs.KindOf(undoErr); kind != errs.KindStateConflict {
		return nil, undoErr
	}
	wal, walErr := owner.changes.ReadInterruptedPostgresReplicationWAL(ctx, ref, revision, actor, now)
	if walErr == nil {
		if wal.ObservationRevision != 0 {
			return nil, nil
		}
		if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: wal.Conditions}, session, 0, 0); err != nil {
			return nil, err
		}
		return encodeInterruptedPostgresWALRecoveryDelivery(wal, 0)
	}
	if kind, _ := errs.KindOf(walErr); kind != errs.KindStateConflict {
		return nil, walErr
	}
	scope, err := owner.changes.ReadInterruptedPostgresReplicationBridge(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		scope, err = owner.changes.ReadInterruptedPostgresReplicationBridgeCreate(ctx, ref, revision, actor, now)
	}
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		attach, err := owner.changes.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, revision, actor, now)
		if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
			return owner.prepareInterruptedPostgresProtectedSourceRecoveryDelivery(
				ctx,
				ref,
				revision,
				actor,
				session,
				now,
			)
		}
		if err != nil {
			return nil, err
		}
		var detach *executionplan.PostgresReplicationBridgeDetachRecovery
		if attach.ObservationRevision > 0 {
			if attach.Observation.SourceEndpointID == "" {
				return nil, nil
			}
			detach = bridgeDetachRecoverySnapshot(attach)
		}
		if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: attach.Conditions}, session, 0, 0); err != nil {
			return nil, err
		}
		return encodeInterruptedPostgresBridgeRetirement(
			attach.PostgresReplicationBridgeRetirement,
			actor,
			bridgeAttachRecoverySnapshot(attach),
			detach,
		)
	}
	if err != nil {
		return nil, err
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresBridgeRetirement(scope, actor, nil, nil)
}

func encodeInterruptedPostgresBridgeRetirement(
	scope native.PostgresReplicationBridgeRetirement,
	replacement workexecution.Identity,
	attach *executionplan.PostgresReplicationBridgeAttachRecovery,
	detach *executionplan.PostgresReplicationBridgeDetachRecovery,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresBridgeRetirementScope(scope, replacement)
	wire.AttachRecovery, wire.DetachRecovery = attach, detach
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func interruptedPostgresBridgeRetirementScope(
	scope native.PostgresReplicationBridgeRetirement,
	replacement workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	return executionplan.PostgresReplicationBridgeRetirementScope{
		Forward: scope.Forward, Replacement: replacement, Plan: scope.Plan, Cutover: scope.Cutover,
		VerifyCandidateRevision: scope.VerifyCandidateRevision, Create: scope.Create, Created: scope.Created, CreatedRevision: scope.CreatedRevision,
		StandbyAccessRetiredRevision: scope.StandbyAccessRetiredRevision, StandbyAccessRetiredEvidence: scope.StandbyAccessRetiredEvidence,
		ProtectedSourceTLSRetiredRevision: scope.ProtectedSourceTLSRetiredRevision,
		ProtectedSourceTLSRetiredEvidence: scope.ProtectedSourceTLSRetiredEvidence,
		Review: executionplan.PostgresRuntimeChangeReview{Source: scope.Slot.Source, Bridge: scope.Topology,
			SlotNonce: scope.Slot.AllocationNonce, MaximumRetainedWALBytes: scope.Slot.MaximumRetainedWALBytes, SeedTools: scope.Slot.SeedTools},
	}
}

func bridgeAttachRecoverySnapshot(
	scope native.PostgresReplicationBridgeAttachRecovery,
) *executionplan.PostgresReplicationBridgeAttachRecovery {
	return &executionplan.PostgresReplicationBridgeAttachRecovery{Attach: scope.Attach, Attached: scope.Attached,
		AttachedRevision: scope.AttachedRevision}
}

func bridgeDetachRecoverySnapshot(
	scope native.PostgresReplicationBridgeAttachRecovery,
) *executionplan.PostgresReplicationBridgeDetachRecovery {
	return &executionplan.PostgresReplicationBridgeDetachRecovery{
		Observed: scope.Observation,
		Revision: scope.ObservationRevision,
	}
}

func (owner *InstanceRestoreWork) PostgresReplicationBridgeRetirement(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	actor := authorization.Identity()
	if executionplan.IsPostgresReplicationInterruptedStartRequest(request) {
		return owner.recordInterruptedPostgresServingStart(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationInterruptedCreateRequest(request) {
		return owner.recordInterruptedPostgresServingCreate(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationInterruptedStorageRequest(request) {
		return owner.recordInterruptedPostgresStorageTransfer(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationInterruptedShutdownRequest(request) {
		return owner.recordInterruptedPostgresPrivateShutdown(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationInterruptedPromotionRequest(request) {
		return owner.recordInterruptedPostgresPrivatePromotion(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationBeforeEnableRequest(request) {
		return owner.recordInterruptedPostgresBeforeEnable(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationVerifyFinalDataRecoveryRequest(request) {
		return owner.recordInterruptedPostgresVerifyFinalData(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationWriterRecoveryDrainRequest(request) {
		return owner.continueInterruptedPostgresWriterRecoveryDrain(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationWriterFenceCutoffRequest(request) {
		return owner.recordInterruptedPostgresWriterFenceCutoff(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationWriterFenceAttachedAdmissionRequest(request) {
		return owner.admitInterruptedPostgresWriterFenceAttached(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationWriterFenceAttachedResultRequest(request) {
		return owner.recordInterruptedPostgresWriterFenceAttached(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationWriterDisconnectRetryAdmissionRequest(request) {
		return owner.admitInterruptedPostgresWriterDisconnectRetry(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationWriterDisconnectRetryResultRequest(request) {
		return owner.recordInterruptedPostgresWriterDisconnectRetry(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationWriterFenceRecoveryObservationRequest(request) {
		return owner.recordInterruptedPostgresWriterFence(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationStandbyAccessRetirementRequest(request) ||
		executionplan.IsPostgresReplicationStandbyAccessRetryRequest(request) {
		return owner.continueInterruptedPostgresStandbyAccessRetirement(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationStandbyRemovalRequest(request) ||
		executionplan.IsPostgresReplicationStandbyRemovalRetryRequest(request) {
		return owner.continueInterruptedPostgresStandbyRemoval(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationStandbyStopRequest(request) ||
		executionplan.IsPostgresReplicationStandbyStopRetryRequest(request) {
		return owner.continueInterruptedPostgresStandbyStop(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationStandbyRecoveryRequest(request) {
		return owner.recordInterruptedPostgresStandbyRecovery(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(request) {
		return owner.continueInterruptedPostgresProtectedSourceTLSRetirementRecovery(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationProtectedSourceTLSRetirementRequest(request) {
		return owner.continueInterruptedPostgresProtectedSourceTLSRetirement(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(request) {
		return owner.continueInterruptedPostgresProtectedSourceRoleRetirementRecovery(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationProtectedSourceRoleRetirementRequest(request) {
		return owner.continueInterruptedPostgresProtectedSourceRoleRetirement(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationProtectedSourceReloadRecoveryRequest(request) {
		return owner.continueInterruptedPostgresProtectedSourceReloadRecovery(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationProtectedSourceReloadRequest(request) {
		return owner.continueInterruptedPostgresProtectedSourceReload(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationProtectedSourceSQLRecoveryRequest(request) {
		return owner.recordInterruptedPostgresProtectedSourceSQLRecovery(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationProtectedSourceUndoContinuationRequest(request) {
		return owner.continueInterruptedPostgresProtectedSourceFileUndo(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationProtectedSourceFileUndoRequest(request) {
		return owner.continueInterruptedPostgresProtectedSourceUndo(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationProtectedSourceRecoveryRequest(request) {
		return owner.recordInterruptedPostgresProtectedSourceRecovery(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationWALUndoRequest(request) {
		return owner.continueInterruptedPostgresWALUndo(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationWALRecoveryRequest(request) {
		return owner.recordInterruptedPostgresWALRecovery(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationAdmittedSeedStageRequest(request) {
		return owner.continueInterruptedPostgresAdmittedSeedStage(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationAdmittedSeedRemovalRequest(request) {
		return owner.continueInterruptedPostgresAdmittedSeedRemoval(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationSeedStopRequest(request) {
		return owner.continueInterruptedPostgresSeedStop(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationSeedObservationRequest(request) {
		return owner.recordInterruptedPostgresSeedObservation(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationSeedHelperRetirementRequest(request) {
		return owner.continueInterruptedPostgresSeedHelperRetirement(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationSeedStageRetirementRequest(request) {
		return owner.continueInterruptedPostgresSeedStageRetirement(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationSlotRetirementRequest(request) {
		return owner.continueInterruptedPostgresSlotRetirement(ctx, actor, session, request)
	}
	if request.GetSlotObserved() != nil {
		return owner.recordInterruptedPostgresSlotRecovery(ctx, actor, session, request)
	}
	if executionplan.IsPostgresReplicationBridgeDetachRequest(request) {
		return owner.continueInterruptedPostgresBridgeDetach(ctx, actor, session, request)
	}
	if request.GetAttachObserved() != nil {
		return owner.recordInterruptedPostgresBridgeAttach(ctx, actor, session, request)
	}
	if request.GetCreated() != nil {
		return owner.recoverInterruptedPostgresBridgeCreated(ctx, actor, session, request)
	}
	claimed, preflight, observed, err := executionplan.DecodePostgresReplicationBridgeRetirementRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	if !workexecution.SameAssignment(forward, view.Attempt.Attempt) ||
		view.Work.Task.Task.Action != workexecution.ActionUpdate {
		return nil, errs.New(
			errs.KindStateConflict,
			"PostgreSQL bridge retirement differs from the original assignment",
		)
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	result := executionplan.PostgresReplicationBridgeRetirementResult{}
	if observed != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationBridgeSettlement(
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
		if claimed.StandbyAccessRetiredRevision != prepared.StandbyAccessRetiredRevision ||
			claimed.StandbyAccessRetiredEvidence != prepared.StandbyAccessRetiredEvidence ||
			claimed.ProtectedSourceTLSRetiredRevision != prepared.ProtectedSourceTLSRetiredRevision ||
			claimed.ProtectedSourceTLSRetiredEvidence != prepared.ProtectedSourceTLSRetiredEvidence {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return nil, errs.New(
				errs.KindStateConflict,
				"PostgreSQL bridge settlement lost the exact source TLS retirement",
			)
		}
		var committed int64
		if prepared.ProtectedSourceTLSRetiredRevision != 0 {
			committed, err = owner.changes.CommitInterruptedPostgresReplicationBridgeSettlement(ctx, prepared, session)
		} else {
			committed, err = owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, prepared.Change, session, observed.GrantRevision, prepared.ReplayRevision)
		}
		if err != nil {
			return nil, err
		}
		receipt := prepared.ReceiptRevision
		if receipt == 0 {
			receipt = committed
		}
		result.Grant, result.Observation, result.Revision, result.Evidence = &prepared.Grant, &prepared.Observation, receipt, prepared.Evidence
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
	}
	scope, err := owner.changes.ReadInterruptedPostgresReplicationBridge(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresBridgeRetirement(scope, actor, nil, nil)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL bridge retirement scope changed")
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationBridgeRetirement(
		ctx,
		ref,
		revision,
		actor,
		preflight,
		now,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
		ctx, ref, actor,
		prepared.Change,
		session,
		scope.CreatedRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	if committed != 0 {
		prepared.Grant.Revision = committed
		result.Grant, result.Revision = &prepared.Grant, committed
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}

func (owner *InstanceRestoreWork) recoverInterruptedPostgresBridgeCreated(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, observed, err := executionplan.DecodePostgresReplicationBridgeRetirementCreatedRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationBridgeCreate(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	// A repeated report still carries the scope delivered before the receipt.
	scope.Created, scope.CreatedRevision = claimed.Created, claimed.CreatedRevision
	delivery, err := encodeInterruptedPostgresBridgeRetirement(scope, actor, nil, nil)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL bridge Create recovery scope changed")
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationBridgeCreated(
		ctx,
		ref,
		revision,
		actor,
		&observed,
		now,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
		ctx, ref, actor,
		prepared.Change,
		session,
		scope.Create.Revision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			Created: &prepared.Receipt, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresBridgeAttach(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, observed, err := executionplan.DecodePostgresReplicationBridgeAttachObservationRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresBridgeRetirement(
		scope.PostgresReplicationBridgeRetirement,
		actor,
		bridgeAttachRecoverySnapshot(scope),
		nil,
	)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL bridge Attach recovery scope changed")
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationBridgeAttachObservation(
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
		max(scope.Attach.Revision, scope.AttachedRevision),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			AttachObservation: &prepared.Observation, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
