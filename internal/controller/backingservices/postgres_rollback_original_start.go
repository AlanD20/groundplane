package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PostgresRollbackEnable(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRollbackEnableRequest,
) (*agentpb.BackingChangePostgresRollbackEnableGrant, error) {
	claimed, observed, err := executionplan.DecodePostgresRollbackEnableRequest(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareDirectPostgresRollbackEnableOriginal(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.PostgresRollbackEnableOriginalRequest{VerifyRevision: observed.VerifyRevision,
			Observation: rollbackOriginalObservation(observed.Observation)},
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		observed.VerifyRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresRollbackEnableGrant(
		request,
		prepared.Effect,
		revision,
		prepared.RecordedAt,
		prepared.ReplayRevision > 0,
	)
}

func (owner *InstanceRestoreWork) PostgresRollbackStarted(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRollbackStartedReport,
) (*agentpb.BackingChangePostgresRollbackStartedAck, error) {
	claimed, observed, err := executionplan.DecodePostgresRollbackStartedReport(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareDirectPostgresRollbackOriginalStarted(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.PostgresRollbackOriginalStartedRequest{GrantRevision: observed.GrantRevision,
			Original: rollbackStartedObservation(
				observed.Original,
			), Candidate: rollbackFencedRuntime(observed.Candidate),
			ObservedAt: observed.ObservedAt},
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
	return executionplan.EncodePostgresRollbackStartedAck(request, revision, prepared.Receipt.Proof)
}

func rollbackStartedObservation(
	observed executionplan.PostgresRollbackStartedRuntime,
) backingchange.PostgresRollbackStartedRuntime {
	return backingchange.PostgresRollbackStartedRuntime{
		ContainerID:    observed.ContainerID,
		LocalImageID:   observed.LocalImageID,
		ArtifactSHA256: observed.ArtifactSHA256,
		NetworkID:      observed.NetworkID,
		EndpointID:     observed.EndpointID,
		Address:        observed.Address,
		StartedAt:      observed.StartedAt,
		Storage:        observed.Storage,
	}
}
