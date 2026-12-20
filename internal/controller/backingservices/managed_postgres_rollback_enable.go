package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) ManagedPostgresRollbackEnableOriginal(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRollbackEnableRequest,
) (*agentpb.BackingChangeManagedPostgresRollbackEnableGrant, error) {
	claimed, verificationRevision, verificationProof, err := executionplan.OpenManagedPostgresRollbackEnableRequest(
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
	prepared, err := owner.changes.PrepareManagedPostgresRollbackEnableOriginal(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		verificationRevision,
		verificationProof,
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
		verificationRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRollbackEnableGrant(
		request,
		prepared.Assignment,
		executionplan.ManagedPostgresRollbackEnableAdmission{
			Effect: prepared.Effect, Revision: revision, AdmittedAt: prepared.RecordedAt, Replay: prepared.ReplayRevision != 0, OriginalArtifact: prepared.Artifact,
		},
	)
}

func (owner *InstanceRestoreWork) ReportManagedPostgresRollbackStarted(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeManagedPostgresRollbackStartedReport,
) (*agentpb.BackingChangeManagedPostgresRollbackStartedAck, error) {
	claimed, observation, err := executionplan.OpenManagedPostgresRollbackStartedReport(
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
	prepared, err := owner.changes.PrepareManagedPostgresRollbackStarted(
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
	return executionplan.EncodeManagedPostgresRollbackStartedAck(report, revision, prepared.Proof)
}
