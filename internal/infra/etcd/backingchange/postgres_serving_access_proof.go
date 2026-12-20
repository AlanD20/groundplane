package backingchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func postgresServingAccessProofKey(workID string) string {
	return CandidateLaunchKey(workID) + "/postgres-serving-access"
}

type storedPostgresServingAccessProof struct {
	EndpointProof workexecution.Input                        `json:"endpoint_proof"`
	Review        workexecution.Input                        `json:"review"`
	ProcessSHA256 string                                     `json:"process_sha256"`
	ObservedAt    time.Time                                  `json:"observed_at"`
	ChecksSHA256  string                                     `json:"checks_sha256"`
	CheckCount    int                                        `json:"check_count"`
	Replacement   postgrescandidateaccess.ServingReplacement `json:"replacement,omitzero"`
}

func postgresServingProcessDigest(observed executionplan.PostgresServingObservation) (string, error) {
	if err := observed.Validate(); err != nil {
		return "", err
	}
	observed.ObservedAt = time.Time{}
	raw, err := json.Marshal(observed)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func (repository *Repository) postgresServingConsumerAccess(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	inputs InstanceInputs,
	witness storedPostgresServing,
	endpointProof workexecution.Input,
	receiptRevision int64,
) ([]keyvalue.Condition, error) {
	if len(inputs.Access) == 0 {
		return nil, nil
	}
	access, err := repository.readInstancePostgresProofAccess(ctx, loaded.state.Plan, inputs, revision)
	if err != nil {
		return nil, err
	}
	defer access.Clear()
	_, original, basis, err := repository.readVerifiedPostgresCandidateBasis(ctx, ref, revision, loaded)
	if err != nil {
		return nil, err
	}
	if original.ConsumerCount != len(access.Consumers) || original.CredentialsVerified != len(access.Credentials) {
		return nil, conflict("PostgreSQL serving publication differs from its reviewed consumer credentials")
	}
	confirmed, err := repository.RequirePostgresServingAccessProof(
		ctx,
		ref.WorkID,
		revision,
		witness.GrantRevision,
		receiptRevision,
		endpointProof,
		original.Scope.Review,
		witness.Observation,
		loaded.view.Attempt.Attempt.Deadline,
	)
	if err != nil {
		return nil, err
	}
	return JoinPostgresCredentialReadConditions(access.Conditions, basis, confirmed)
}

// RequirePostgresServingAccessProof joins the independent credential probe to
// a later serving observation in the same Controller transaction.
func (repository *Repository) RequirePostgresServingAccessProof(
	ctx context.Context,
	workID string,
	revision, grantRevision, receiptRevision int64,
	endpointProof, review workexecution.Input,
	observed executionplan.PostgresServingObservation,
	deadline time.Time,
) ([]keyvalue.Condition, error) {
	key := postgresServingAccessProofKey(workID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	proof, err := readCandidateCheckpoint[storedPostgresServingAccessProof](rows[0], key, grantRevision, revision)
	if err != nil {
		return nil, err
	}
	if receiptRevision > 0 && rows[0].ModRevision >= receiptRevision {
		return nil, conflict("PostgreSQL serving access proof must precede its serving receipt")
	}
	process, err := postgresServingProcessDigest(observed)
	matrix := workexecution.Input{ID: proof.Review.ID, SHA256: proof.ChecksSHA256}
	if err != nil || proof.EndpointProof != endpointProof || endpointProof.Validate() != nil ||
		proof.Review != review || review.Validate() != nil || proof.CheckCount <= 0 || matrix.Validate() != nil ||
		proof.ProcessSHA256 != process || proof.ObservedAt.Before(observed.PostmasterStartedAt) ||
		proof.ObservedAt.After(observed.ObservedAt) {
		return nil, conflict("PostgreSQL serving receipt lacks the exact verified access checkpoint")
	}
	return repository.postgresServingAccessProofGuards(ctx, workID, revision, grantRevision, rows[0].ModRevision,
		proof, observed.Candidate, deadline)
}

// PreparePostgresServingAccessProof receives the exact native serving
// credential authority independently rechecked by the Controller.
func (repository *Repository) PreparePostgresServingAccessProof(ctx context.Context, ref AttemptRef, revision int64,
	request postgrescandidateaccess.ServingRequest, proof postgrescandidateaccess.ServingAccessProof,
	guards []keyvalue.Condition, at, deadline time.Time,
) (PreparedCandidateCheckpoint[storedPostgresServingAccessProof], error) {
	var zero PreparedCandidateCheckpoint[storedPostgresServingAccessProof]
	if request.Replacement != (postgrescandidateaccess.ServingReplacement{}) {
		return zero, conflict("PostgreSQL replacement proof requires its separate recovery authorization")
	}
	return repository.preparePostgresServingAccessProof(ctx, ref, revision, request, proof, guards, at, deadline)
}

func (repository *Repository) preparePostgresServingAccessProof(ctx context.Context, ref AttemptRef, revision int64,
	request postgrescandidateaccess.ServingRequest, proof postgrescandidateaccess.ServingAccessProof,
	guards []keyvalue.Condition, at, deadline time.Time,
) (PreparedCandidateCheckpoint[storedPostgresServingAccessProof], error) {
	var zero PreparedCandidateCheckpoint[storedPostgresServingAccessProof]
	if proof.Validate(request, at, deadline) != nil || len(guards) == 0 {
		return zero, conflict("PostgreSQL serving access proof differs from its grant")
	}
	key := postgresServingAccessProofKey(ref.WorkID)
	current := workqueue.Change{Conditions: guards}
	process, err := postgresServingProcessDigest(proof.Serving)
	if err != nil {
		return zero, err
	}
	proposed := storedPostgresServingAccessProof{
		EndpointProof: proof.EndpointProof,
		Review:        proof.Review,
		ProcessSHA256: process,
		ObservedAt:    proof.Serving.ObservedAt,
		ChecksSHA256:  proof.ChecksSHA256,
		CheckCount:    proof.CheckCount,
		Replacement:   request.Replacement,
	}
	validate := func(retained storedPostgresServingAccessProof) error {
		if retained.ObservedAt.After(proposed.ObservedAt) ||
			retained.ObservedAt.Before(proof.Serving.PostmasterStartedAt) {
			return conflict("PostgreSQL serving access proof moved backwards")
		}
		retained.ObservedAt = proposed.ObservedAt
		if retained != proposed {
			return conflict("PostgreSQL serving access proof differs from its durable checkpoint")
		}
		return nil
	}
	prepared, err := prepareCandidateCheckpoint(ctx, repository, current, key, revision, request.GrantRevision,
		nil, validate)
	if err != nil || prepared.Observation != nil {
		return prepared, err
	}
	return prepareCandidateCheckpoint(
		ctx,
		repository,
		current,
		key,
		revision,
		request.GrantRevision,
		&proposed,
		validate,
	)
}
