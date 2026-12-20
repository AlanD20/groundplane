package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresCandidateCredentialAuthority joins the reviewed credential closure
// to the exact isolated PostgreSQL generation. Access holds opaque encrypted
// facts, which the caller must clear.
type PostgresCandidateCredentialAuthority struct {
	Plan             change.Plan
	Access           PostgresCandidateAccess
	Recovery         executionplan.PostgresRecoveryObservation
	RecoveryRevision int64
}

// PreparePostgresCandidateCredentialAuthority permits read authority only
// after the private generation was acknowledged and before its clean shutdown.
// The supplied native session compares must be joined before releasing a slot.
func (repository *Repository) PreparePostgresCandidateCredentialAuthority(ctx context.Context,
	ref AttemptRef, revision int64, request *agentpb.BackingChangeLaunchRequest, at time.Time,
) (_ PostgresCandidateCredentialAuthority, resultErr error) {
	var zero PostgresCandidateCredentialAuthority
	recovery, err := repository.PreparePostgresRecovery(ctx, ref, revision, request, nil, at)
	if err != nil {
		return zero, err
	}
	shutdown, err := repository.preparePostgresShutdownAfterRecovery(ctx, ref, revision, nil, recovery, at)
	if err != nil {
		return zero, err
	}
	if shutdown.Observation != nil || len(shutdown.Change.Mutations) != 0 {
		return zero, conflict("PostgreSQL candidate credentials require an active private generation")
	}
	snapshot, err := repository.Read(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	var access PostgresCandidateAccess
	if snapshot.Plan.Operation == change.ReplaceWithDatabase {
		access, err = repository.PreparePostgresLogicalCandidateAccess(
			ctx,
			ref,
			revision,
			request.GetGrantRevision(),
			at,
		)
	} else {
		access, err = repository.PreparePostgresInstanceAccess(ctx, ref, revision, request.GetGrantRevision(), at)
	}
	if err != nil {
		return zero, err
	}
	defer func() {
		if resultErr != nil {
			access.Clear()
		}
	}()
	access.Conditions, err = JoinPostgresCredentialReadConditions(access.Conditions, shutdown.Change.Conditions)
	if err != nil {
		return zero, err
	}
	return PostgresCandidateCredentialAuthority{Plan: snapshot.Plan, Access: access,
		Recovery: *recovery.Observation, RecoveryRevision: recovery.ReplayRevision}, nil
}
