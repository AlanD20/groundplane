package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PostgresRollbackInspection(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRollbackInspectionRequest,
) (_ *agentpb.BackingChangePostgresRollbackInspectionDelivery, resultErr error) {
	claimed, err := executionplan.DecodePostgresRollbackInspectionRequest(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	material, err := owner.changes.ReadDirectPostgresRollbackInspectionMaterial(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		request.GetFenceRevision(),
		request.GetOriginalArtifact(),
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	delivery := &agentpb.BackingChangePostgresRollbackInspectionDelivery{Accepted: proto.CloneOf(request),
		CandidateRuntime: material.CandidateRuntime, PriorRuntime: material.PriorRuntime, OriginalArtifact: material.OriginalArtifact}
	defer func() {
		if resultErr != nil {
			executionplan.ClearPostgresRollbackInspectionDelivery(delivery)
		}
	}()
	if err := executionplan.ValidatePostgresRollbackInspectionDelivery(delivery, request); err != nil {
		return nil, err
	}
	conditions, err := keyvalue.MergeExactGuards(material.Conditions, guards)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, conditions); err != nil {
		return nil, err
	}
	return delivery, nil
}

func (owner *InstanceRestoreWork) PostgresRollbackFencePreflight(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRollbackFencePreflight,
) (*agentpb.BackingChangePostgresRollbackFenceGrant, error) {
	claimed, observed, err := executionplan.DecodePostgresRollbackPreflight(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareDirectPostgresRollbackFenceGrant(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.PostgresRollbackPreflight{
			Original:   rollbackFencedRuntime(observed.Original),
			Serving:    observed.Serving,
			ObservedAt: observed.ObservedAt,
		},
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		view.Attempt.Revision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresRollbackFenceGrant(
		request,
		prepared.Effect,
		revision,
		prepared.ReplayRevision > 0,
	)
}

func (owner *InstanceRestoreWork) PostgresRollbackFenceAction(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRollbackFenceActionRequest,
) (*agentpb.BackingChangePostgresRollbackFenceActionAck, error) {
	claimed, action, err := executionplan.DecodePostgresRollbackFenceAction(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	var kind backingchange.PostgresFenceAction
	switch action.Action {
	case agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_DISABLE_RESTART:
		kind = backingchange.PostgresFenceDisableRestart
	case agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_REQUEST_SHUTDOWN:
		kind = backingchange.PostgresFenceRequestShutdown
	default:
		return nil, invalidPostgresFenceMessage()
	}
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareDirectPostgresRollbackFenceAction(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.PostgresRollbackFenceActionRequest{
			Action:        kind,
			GrantRevision: action.GrantRevision,
			Candidate:     action.Candidate,
		},
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		action.GrantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresRollbackFenceActionAck(request, revision, prepared.ReplayRevision > 0)
}

func (owner *InstanceRestoreWork) PostgresRollbackFenceReport(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRollbackFenceReport,
) (*agentpb.BackingChangePostgresRollbackFenceReceiptAck, error) {
	claimed, observed, err := executionplan.DecodePostgresRollbackFenceReport(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareDirectPostgresRollbackFenceReceipt(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.PostgresRollbackFenceReceiptRequest{
			GrantRevision: observed.GrantRevision,
			Original:      rollbackFencedRuntime(observed.Original),
			Candidate:     rollbackFencedRuntime(observed.Candidate),
			ObservedAt:    observed.ObservedAt,
		},
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		observed.GrantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresRollbackFenceReceiptAck(
		request,
		revision,
		prepared.Receipt.Proof,
		prepared.RecordedAt,
	)
}

func (owner *InstanceRestoreWork) PostgresRollbackOriginalReport(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRollbackOriginalReport,
) (*agentpb.BackingChangePostgresRollbackOriginalAck, error) {
	claimed, observed, err := executionplan.DecodePostgresRollbackOriginalReport(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareDirectPostgresRollbackOriginal(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		rollbackOriginalObservation(observed),
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		observed.FenceRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresRollbackOriginalAck(request, revision, prepared.Receipt.Proof)
}

func (owner *InstanceRestoreWork) authorizePostgresRollbackCheckpoint(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	claimed workexecution.Attempt,
) (workqueue.ResumeView, []keyvalue.Condition, error) {
	var zero workqueue.ResumeView
	if owner == nil || ctx == nil || claimed.Executor != authorization.Identity() {
		return zero, nil, errs.New(errs.KindStateConflict, "PostgreSQL rollback requires its authenticated Agent")
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return zero, nil, err
	}
	view, err := owner.readClaimedRunningAttempt(ctx, claimed)
	if err != nil {
		return zero, nil, err
	}
	if view.Work.Task.Task.Action != workexecution.ActionRollback ||
		view.Work.Item.Item.Phase != workexecution.Running {
		return zero, nil, errs.New(
			errs.KindStateConflict,
			"PostgreSQL rollback checkpoint requires its running rollback Task",
		)
	}
	return view, guards, nil
}

func rollbackFencedRuntime(observed executionplan.PostgresRollbackFencedRuntime) backingchange.PostgresFencePresent {
	return backingchange.PostgresFencePresent{ContainerID: observed.ContainerID, StartedAt: observed.StartedAt,
		FinishedAt: observed.FinishedAt, Storage: observed.Storage, Status: "exited", RestartDisabled: true}
}

func rollbackOriginalObservation(
	observed executionplan.PostgresRollbackOriginalReport,
) backingchange.PostgresRollbackOriginalRequest {
	return backingchange.PostgresRollbackOriginalRequest{
		FenceRevision:          observed.FenceRevision,
		Original:               rollbackFencedRuntime(observed.Original),
		Candidate:              rollbackFencedRuntime(observed.Candidate),
		OriginalImageID:        observed.OriginalImageID,
		OriginalArtifactSHA256: observed.OriginalArtifactSHA256,
		ObservedAt:             observed.ObservedAt,
	}
}
