package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) ManagedPostgresRollbackOriginalArtifact(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactRequest,
) (*agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactDelivery, error) {
	claimed, fenceRevision, fenceProof, err := executionplan.OpenManagedPostgresRollbackOriginalArtifactRequest(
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
	material, err := owner.changes.ReadManagedPostgresRollbackOriginalMaterial(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		fenceRevision,
		fenceProof,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer clear(material.Artifact)
	conditions, err := keyvalue.MergeExactGuards(material.Conditions, guards)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, conditions); err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRollbackOriginalArtifactDelivery(
		request,
		material.Assignment,
		material.Artifact,
	)
}

func (owner *InstanceRestoreWork) ReportManagedPostgresRollbackOriginal(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeManagedPostgresRollbackOriginalReport,
) (*agentpb.BackingChangeManagedPostgresRollbackOriginalAck, error) {
	claimed, observation, err := executionplan.OpenManagedPostgresRollbackOriginalReport(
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
	prepared, err := owner.changes.PrepareManagedPostgresRollbackOriginal(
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
		observation.FenceRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRollbackOriginalAck(report, revision, prepared.Proof)
}
