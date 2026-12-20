package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// PrepareInterruptedPostgresServingProofCredentials opens the review for proof
// validation and exact replay. Password delivery uses the absence-only route.
func (repository *Repository) PrepareInterruptedPostgresServingProofCredentials(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request postgrescandidateaccess.ServingRequest,
	replacement workexecution.Identity,
	at time.Time,
) (PostgresServingCredentialAuthority, error) {
	return repository.prepareInterruptedPostgresServingCredentials(ctx, ref, revision, request, replacement, at, true)
}

func (repository *Repository) PrepareInterruptedPostgresServingAccessProof(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request postgrescandidateaccess.ServingRequest,
	proof postgrescandidateaccess.ServingAccessProof,
	replacement workexecution.Identity,
	session []keyvalue.Condition,
	at time.Time,
) (PreparedCandidateCheckpoint[storedPostgresServingAccessProof], error) {
	var zero PreparedCandidateCheckpoint[storedPostgresServingAccessProof]
	if len(session) == 0 {
		return zero, conflict("interrupted PostgreSQL proof requires the authenticated replacement session")
	}
	authority, err := repository.prepareInterruptedPostgresServingCredentials(
		ctx,
		ref,
		revision,
		request,
		replacement,
		at,
		true,
	)
	if err != nil {
		return zero, err
	}
	defer authority.Candidate.Access.Clear()
	runtimeChange := authority.Candidate.Plan.Operation == change.ChangeRuntime
	if !runtimeChange && proof.Review != authority.Proof.Scope.Review {
		return zero, conflict("interrupted PostgreSQL proof differs from its reviewed credential scope")
	}
	limit := keyvalue.MaximumOperations
	if runtimeChange {
		limit = keyvalue.MaximumDirectPostgresRestoreOperationsPerArm
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(limit, authority.Candidate.Access.Conditions, session)
	if err != nil {
		return zero, err
	}
	prepared, err := repository.preparePostgresServingAccessProof(
		ctx,
		ref,
		revision,
		request,
		proof,
		guards,
		at,
		request.Replacement.ExpiresAt,
	)
	if err != nil {
		return zero, err
	}
	prepared.Change.Conditions, err = joinPostgresCredentialReadConditionsWithin(limit, prepared.Change.Conditions)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	return prepared, nil
}

func (repository *Repository) postgresServingAccessProofGuards(
	ctx context.Context,
	workID string,
	revision, grantRevision,
	proofRevision int64,
	proof storedPostgresServingAccessProof,
	candidate executionplan.StartedBackingPostgresCandidate,
	originalDeadline time.Time,
) ([]keyvalue.Condition, error) {
	guards := []keyvalue.Condition{{Key: postgresServingAccessProofKey(workID), ModRevision: proofRevision}}
	replacement := proof.Replacement
	if replacement == (postgrescandidateaccess.ServingReplacement{}) {
		if !proof.ObservedAt.Before(originalDeadline) {
			return nil, conflict("PostgreSQL serving access proof followed the original attempt deadline")
		}
		return guards, nil
	}
	key := interruptedPostgresServingProbeKey(workID, replacement.Identity.Generation)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := decode[interruptedPostgresServingProbe](interruptedPostgresServingProbeKind, rows[0], key, revision)
	if err != nil || rows[0].ModRevision != replacement.AuthorizationRevision || rows[0].ModRevision >= proofRevision ||
		saved.Forward.validate() != nil || saved.Forward.WorkID != workID ||
		saved.Replacement != replacement.Identity || saved.Replacement.Validate() != nil ||
		saved.Replacement.HostID != saved.Forward.Executor.HostID || saved.Replacement.Generation <= saved.Forward.Executor.Generation ||
		saved.GrantRevision != grantRevision || saved.DispatchRevision <= 0 || saved.DispatchRevision >= grantRevision ||
		saved.Endpoint != proof.EndpointProof || saved.Review != proof.Review || saved.Candidate != candidate ||
		!saved.ExpiresAt.Equal(replacement.ExpiresAt) {
		return nil, conflict("PostgreSQL serving access proof lost its exact recovery authorization")
	}
	if _, err := openInterruptedPostgresServingProbe(rows[0], key, revision, saved, proof.ObservedAt); err != nil {
		return nil, err
	}
	return append(guards, keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision}), nil
}
