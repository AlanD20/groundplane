package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresReplicationStandbyPreparation reopens the exact committed Created
// receipt under the current Agent claim. Starting it requires a separate grant.
func (owner *InstanceRestoreWork) PostgresReplicationStandbyPreparation(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangePostgresReplicationStandbyPreparationRequest,
) (*agentpb.BackingChangePostgresReplicationStandbyPreparationDelivery, error) {
	if owner == nil || ctx == nil {
		return nil, invalidPostgresReplicationStandbyPreparationCheckpoint()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, request, err := executionplan.OpenPostgresReplicationStandbyPreparationRequest(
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
		return nil, invalidPostgresReplicationStandbyPreparationCheckpoint()
	}
	prepared, err := owner.changes.ReadPostgresReplicationStandbyPreparation(ctx, backingChangeAttemptRef(attempt),
		view.Work.ReadRevision, request.VerifyCandidateRevision, at)
	if err != nil {
		return nil, err
	}
	if len(prepared.Change.Mutations) != 0 || prepared.ReplayRevision != request.CreatedRevision ||
		prepared.Evidence != request.CreatedEvidence {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return nil, invalidPostgresReplicationStandbyPreparationCheckpoint()
	}
	guards, err := keyvalue.MergeExactGuards(prepared.Change.Conditions, session)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, guards); err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationStandbyPreparationDelivery(
		wire,
		authorization.Identity(),
		executionplan.PostgresReplicationStandbyPreparationDelivery{
			Preparation: prepared.Preparation,
			Created:     prepared.Created,
			Seed:        prepared.Seed,
			SourceFloor: prepared.SourceFloor,
			RecordedAt:  prepared.RecordedAt,
		},
	)
}

func invalidPostgresReplicationStandbyPreparationCheckpoint() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL standby preparation requires the exact created-only receipt and authenticated Work attempt",
	)
}
