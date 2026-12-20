package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func postgresAccessProofKey(workID string) string {
	return CandidateLaunchKey(workID) + "/postgres-access"
}

// PreparePostgresCandidateAccessProof binds the non-secret reconciliation
// proof to the acknowledged private process and its active verification
// grant. The controller adds its review and authenticated session guards.
func (repository *Repository) PreparePostgresCandidateAccessProof(ctx context.Context, ref AttemptRef, revision int64,
	request *agentpb.BackingChangePostgresAccessProofRequest, observed *postgrescandidateaccess.Proof, at time.Time,
) (PreparedCandidateCheckpoint[postgrescandidateaccess.Proof], error) {
	var zero PreparedCandidateCheckpoint[postgrescandidateaccess.Proof]
	candidate := request.GetCandidate()
	if (observed == nil) != request.GetLookup() {
		return zero, conflict("PostgreSQL candidate access proof mode is invalid")
	}
	recovery, err := repository.PreparePostgresRecovery(ctx, ref, revision, candidate.GetScope(), nil, at)
	if err != nil {
		return zero, err
	}
	if !matchesPostgresAccessProcess(candidate, recovery) {
		return zero, conflict("PostgreSQL candidate access proof names another private process")
	}
	guards := recovery.Change
	if observed != nil {
		shutdown, err := repository.preparePostgresShutdownAfterRecovery(ctx, ref, revision, nil, recovery, at)
		if err != nil {
			return zero, err
		}
		if shutdown.Observation != nil {
			return zero, conflict("PostgreSQL access proof cannot be recorded after its candidate shutdown")
		}
		guards = shutdown.Change
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	validate := func(proof postgrescandidateaccess.Proof) error {
		return validatePostgresCandidateAccessProof(
			proof,
			candidate,
			loaded.state.Plan.RecoveryPoint,
			loaded.state.Plan.CandidateVolume,
		)
	}
	return prepareCandidateCheckpoint(ctx, repository, guards, postgresAccessProofKey(ref.WorkID),
		revision, recovery.ReplayRevision, observed, validate)
}

func (repository *Repository) requirePostgresCandidateAccessProof(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request *agentpb.BackingChangeLaunchRequest,
	recovery PreparedCandidateCheckpoint[executionplan.PostgresRecoveryObservation],
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	if recovery.Observation == nil || recovery.ReplayRevision <= 0 {
		return zero, conflict("PostgreSQL candidate shutdown requires a private recovery checkpoint")
	}
	candidate := &agentpb.BackingChangePostgresAccessReviewRequest{
		Scope:                      request,
		CandidateContainerId:       recovery.Observation.ContainerID,
		CandidateStartedAtUnixNano: recovery.Observation.StartedAt.UnixNano(),
	}
	key := postgresAccessProofKey(ref.WorkID)
	read, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(read)
	observed, err := readCandidateCheckpoint[postgrescandidateaccess.Proof](
		read[0],
		key,
		recovery.ReplayRevision,
		revision,
	)
	if err != nil {
		return zero, conflict("PostgreSQL candidate shutdown requires a durable access proof")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if err := validatePostgresCandidateAccessProof(observed, candidate, loaded.state.Plan.RecoveryPoint, loaded.state.Plan.CandidateVolume); err != nil {
		return zero, err
	}
	return keyvalue.Condition{Key: key, ModRevision: read[0].ModRevision}, nil
}

func matchesPostgresAccessProcess(candidate *agentpb.BackingChangePostgresAccessReviewRequest,
	recovery PreparedCandidateCheckpoint[executionplan.PostgresRecoveryObservation],
) bool {
	return recovery.Observation != nil && recovery.ReplayRevision > 0 &&
		candidate.GetCandidateContainerId() == recovery.Observation.ContainerID &&
		candidate.GetCandidateStartedAtUnixNano() == recovery.Observation.StartedAt.UnixNano()
}

func validatePostgresCandidateAccessProof(
	proof postgrescandidateaccess.Proof,
	candidate *agentpb.BackingChangePostgresAccessReviewRequest,
	point, volume string,
) error {
	if proof.Scope.PointID != point || proof.Scope.VolumeID != volume ||
		proof.Scope.Plan == (workexecution.Input{}) {
		return conflict("PostgreSQL candidate access proof differs from its approved restore point and volume")
	}
	return postgrescandidateaccess.ValidateProof(proof, candidate)
}
