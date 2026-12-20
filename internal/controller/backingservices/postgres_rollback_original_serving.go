package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PostgresRollbackServing(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRollbackServingReport,
) (*agentpb.BackingChangePostgresRollbackServingAck, error) {
	claimed, observed, err := executionplan.DecodePostgresRollbackServingReport(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, guards, err := owner.authorizePostgresRollbackCheckpoint(ctx, authorization, claimed)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareDirectPostgresRollbackOriginalServing(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.PostgresRollbackOriginalServingRequest{StartedRevision: observed.StartedRevision,
			Original: rollbackStartedObservation(
				observed.Original,
			), Candidate: rollbackFencedRuntime(observed.Candidate),
			StableAlias: observed.StableAlias, NetworkName: observed.NetworkName, ServerVersion: observed.ServerVersion,
			PostmasterStartedAt: observed.PostmasterStartedAt, Primary: observed.Primary, CheckedAt: observed.CheckedAt,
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
		observed.StartedRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresRollbackServingAck(request, executionplan.PostgresRollbackServingReceipt{
		Revision: revision, EndpointProof: prepared.Endpoint.Proof, ServingProof: prepared.Serving.Proof, RecordedAt: prepared.RecordedAt,
	})
}
