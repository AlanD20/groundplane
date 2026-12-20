package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) ManagedPostgresRollbackServing(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRollbackServingRequest,
) (*agentpb.BackingChangeManagedPostgresRollbackServingGrant, error) {
	claimed, switchRevision, switchProof, err := executionplan.OpenManagedPostgresRollbackServingRequest(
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
	prepared, err := owner.changes.PrepareManagedPostgresRollbackServing(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		switchRevision,
		switchProof,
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
		switchRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRollbackServingGrant(
		request,
		prepared.Assignment,
		executionplan.ManagedPostgresRollbackServingAdmission{
			Effect: prepared.Effect, Revision: revision, AdmittedAt: prepared.RecordedAt, Replay: prepared.ReplayRevision != 0,
			DispatchRevision: prepared.DispatchRevision, Before: prepared.Before, OriginalArtifact: prepared.Artifact,
		},
	)
}

func (owner *InstanceRestoreWork) ManagedPostgresRollbackServingDispatch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRollbackServingDispatchRequest,
) (*agentpb.BackingChangeManagedPostgresRollbackServingDispatchAck, error) {
	claimed, dispatch, err := executionplan.OpenManagedPostgresRollbackServingDispatchRequest(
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
	prepared, err := owner.changes.PrepareManagedPostgresRollbackServingDispatch(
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
	return executionplan.EncodeManagedPostgresRollbackServingDispatchAck(
		request,
		revision,
		prepared.ReplayRevision != 0,
	)
}

func (owner *InstanceRestoreWork) ReportManagedPostgresRollbackServing(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeManagedPostgresRollbackServingReport,
) (*agentpb.BackingChangeManagedPostgresRollbackServingAck, error) {
	claimed, observation, err := executionplan.OpenManagedPostgresRollbackServingReport(
		report,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizeManagedPostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackServed(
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
	return executionplan.EncodeManagedPostgresRollbackServingAck(report, revision, prepared.Proof)
}
