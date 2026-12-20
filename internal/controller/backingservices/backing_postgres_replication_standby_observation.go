package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PostgresReplicationStandbyObservation(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangePostgresReplicationStandbyObservationRequest,
) (*agentpb.BackingChangePostgresReplicationStandbyObservationReply, error) {
	if owner == nil || ctx == nil {
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, request, err := executionplan.OpenPostgresReplicationStandbyObservationRequest(
		wire,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	view, err := owner.readClaimedRunningAttempt(ctx, claimed)
	if err != nil {
		return nil, err
	}
	attempt, at := view.Attempt.Attempt, time.Now().UTC()
	if len(session) == 0 || !claimed.StartedAt.Equal(*attempt.StartedAt) || !at.Before(attempt.Deadline) {
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	prepared, err := owner.changes.PreparePostgresReplicationStandbyVerification(ctx, backingChangeAttemptRef(attempt),
		view.Work.ReadRevision, request.VerifyCandidateRevision, request.Observation, at)
	if err != nil {
		return nil, err
	}
	replay := prepared.ReplayRevision > 0
	mutations := prepared.Change.Mutations
	expectedMutations := 4
	if prepared.ObservationRevision == 0 {
		expectedMutations++
	}
	if replay && (len(mutations) != 0 || prepared.ObservationRevision == 0) ||
		!replay && (request.Observation == nil || len(mutations) != expectedMutations) ||
		prepared.Observation.LaunchRevision != request.LaunchRevision ||
		request.Observation != nil && prepared.Observation != *request.Observation {
		keyvalue.ClearMutationValues(mutations)
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	revision, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, session,
		max(request.LaunchRevision, prepared.ObservationRevision), prepared.ReplayRevision)
	if err != nil {
		return nil, err
	}
	if prepared.ObservationRevision != 0 {
		revision = prepared.ObservationRevision
	}
	return executionplan.EncodePostgresReplicationStandbyObservationReply(
		wire,
		authorization.Identity(),
		executionplan.PostgresReplicationStandbyObservationReceipt{
			Observation: prepared.Observation,
			Revision:    revision,
			RecordedAt:  prepared.RecordedAt,
			Evidence:    prepared.Evidence,
		},
	)
}
