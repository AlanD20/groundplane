package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PostgresRollbackRestart(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRollbackRestartRequest,
) (*agentpb.BackingChangePostgresRollbackRestartGrant, error) {
	claimed, action, err := executionplan.DecodePostgresRollbackRestartRequest(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareDirectPostgresRollbackRestartAction(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		rollbackRestartAction(action),
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		action.ServingRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresRollbackRestartGrant(
		request,
		revision,
		prepared.RecordedAt,
		prepared.ReplayRevision > 0,
	)
}

func (owner *InstanceRestoreWork) PostgresRollbackRestartReport(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRollbackRestartReport,
) (*agentpb.BackingChangePostgresRollbackRestartAck, error) {
	claimed, report, err := executionplan.DecodePostgresRollbackRestartReport(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareDirectPostgresRollbackRestartReport(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.PostgresRollbackRestartReport{ActionRevision: report.ActionRevision,
			Action: rollbackRestartAction(report.Action), ObservedAt: report.ObservedAt},
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		report.ActionRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresRollbackRestartAck(request, revision)
}

func rollbackRestartAction(
	action executionplan.PostgresRollbackRestartAction,
) backingchange.PostgresRollbackRestartAction {
	return backingchange.PostgresRollbackRestartAction{
		ServingRevision: action.ServingRevision,
		Original:        rollbackStartedObservation(action.Original),
		Candidate:       rollbackFencedRuntime(action.Candidate),
		Policy:          action.Policy,
	}
}
