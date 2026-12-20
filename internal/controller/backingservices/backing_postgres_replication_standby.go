package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresReplicationStandby serves the already prepared private standby's
// Start authority. The protected preparation record itself has a separate owner.
func (owner *InstanceRestoreWork) PostgresReplicationStandby(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangePostgresReplicationStandbyRequest,
) (*agentpb.BackingChangePostgresReplicationStandbyReply, error) {
	if owner == nil || ctx == nil {
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, request, err := executionplan.OpenPostgresReplicationStandbyRequest(wire, authorization.Identity())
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
	prepared, err := owner.changes.PreparePostgresReplicationStandbyLaunch(ctx, backingChangeAttemptRef(attempt),
		view.Work.ReadRevision, request.VerifyCandidateRevision, request.Launch, at)
	if err != nil {
		return nil, err
	}
	replay := prepared.ReplayRevision > 0
	mutations := prepared.Change.Mutations
	if replay && len(mutations) != 0 || !replay && (request.Launch == nil || len(mutations) != 1) ||
		request.Launch != nil && prepared.Launch != *request.Launch {
		keyvalue.ClearMutationValues(mutations)
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	minimum := max(request.VerifyCandidateRevision, prepared.Launch.ProtectedAccessRevision)
	revision, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, session, minimum, prepared.ReplayRevision)
	if err != nil {
		return nil, err
	}
	ackAt := time.Now()
	if revision <= minimum ||
		!replay && (!ackAt.Before(prepared.RecordedAt.Add(change.PostgresReplicationStandbyDispatchWindow)) ||
			!ackAt.Before(attempt.Deadline)) {
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	return executionplan.EncodePostgresReplicationStandbyReply(
		wire,
		authorization.Identity(),
		executionplan.PostgresReplicationStandbyAdmission{
			Launch: prepared.Launch, Revision: revision, RecordedAt: prepared.RecordedAt, Replay: replay,
		},
	)
}

func invalidPostgresReplicationStandbyCheckpoint() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL standby Start requires the exact authenticated attempt and protected private preparation",
	)
}
