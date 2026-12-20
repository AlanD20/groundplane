package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) ManagedPostgresRollbackSwitch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRollbackSwitchRequest,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchGrant, error) {
	claimed, startedRevision, startedProof, err := executionplan.OpenManagedPostgresRollbackSwitchRequest(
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
	prepared, err := owner.changes.PrepareManagedPostgresRollbackSwitch(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		startedRevision,
		startedProof,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer clear(prepared.Artifact)
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		startedRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRollbackSwitchGrant(
		request,
		prepared.Assignment,
		executionplan.ManagedPostgresRollbackSwitchAdmission{
			Effect: prepared.Effect, Revision: revision, AdmittedAt: prepared.RecordedAt, Replay: prepared.ReplayRevision != 0,
			DispatchRevision: prepared.DispatchRevision, OriginalArtifact: prepared.Artifact,
		},
	)
}

func (owner *InstanceRestoreWork) ManagedPostgresRollbackSwitchDispatch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchRequest,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchAck, error) {
	claimed, dispatch, err := executionplan.OpenManagedPostgresRollbackSwitchDispatchRequest(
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
	prepared, err := owner.changes.PrepareManagedPostgresRollbackSwitchDispatch(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		dispatch,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		dispatch.GrantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRollbackSwitchDispatchAck(request, revision, prepared.ReplayRevision != 0)
}

func (owner *InstanceRestoreWork) ReportManagedPostgresRollbackSwitch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeManagedPostgresRollbackSwitchReport,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchAck, error) {
	claimed, observation, err := executionplan.OpenManagedPostgresRollbackSwitchReport(report, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizeManagedPostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackSwitched(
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
		observation.DispatchRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRollbackSwitchAck(report, revision, prepared.Proof)
}
