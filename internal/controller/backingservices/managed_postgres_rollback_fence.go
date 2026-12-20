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
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) ManagedPostgresRollbackFenceGrant(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRollbackFenceGrantRequest,
) (*agentpb.BackingChangeManagedPostgresRollbackFenceGrant, error) {
	claimed, preflightRevision, err := executionplan.OpenManagedPostgresRollbackFenceGrantRequest(
		request,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizeManagedPostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackFenceGrant(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		preflightRevision,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		preflightRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRollbackFenceGrant(
		request,
		prepared.Effect,
		revision,
		prepared.RecordedAt,
		prepared.ReplayRevision != 0,
	)
}

func (owner *InstanceRestoreWork) ManagedPostgresRollbackFenceAction(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRollbackFenceActionRequest,
) (*agentpb.BackingChangeManagedPostgresRollbackFenceActionAck, error) {
	claimed, action, err := executionplan.OpenManagedPostgresRollbackFenceAction(request, authorization.Identity())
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
	view, guards, err := owner.authorizeManagedPostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackFenceAction(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.ManagedPostgresRollbackFenceActionRequest{
			GrantRevision: action.GrantRevision, Effect: action.Effect, Action: kind,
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
	return executionplan.EncodeManagedPostgresRollbackFenceActionAck(request, revision, prepared.ReplayRevision != 0)
}

func (owner *InstanceRestoreWork) ReportManagedPostgresRollbackFenced(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeManagedPostgresRollbackFencedReport,
) (*agentpb.BackingChangeManagedPostgresRollbackFencedAck, error) {
	claimed, observation, err := executionplan.OpenManagedPostgresRollbackFencedReport(report, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizeManagedPostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackFenced(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		observation,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		observation.GrantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRollbackFencedAck(report, revision, prepared.Proof)
}

func (owner *InstanceRestoreWork) authorizeManagedPostgresRollbackCheckpoint(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	claimed workexecution.Attempt,
) (workqueue.ResumeView, []keyvalue.Condition, error) {
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return workqueue.ResumeView{}, nil, err
	}
	actual := view.Attempt.Attempt.StartedAt
	if actual == nil || claimed.StartedAt == nil || !actual.Equal(*claimed.StartedAt) {
		return workqueue.ResumeView{}, nil, invalidBackingChangeCompletion()
	}
	return view, guards, nil
}
