package backup

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresServingAccessReview contains only public-shaped metadata for the
// protected native serving probe. It does not disclose consumer passwords.
type PostgresServingAccessReview struct {
	Serving   postgrescandidateaccess.ServingRequest
	ReviewRef workexecution.Input
	Review    postgrescandidateaccess.Review
}

func (delivery *PostgresCandidateCredentialDelivery) PostgresServingAccessReview(ctx context.Context,
	auth agentregistration.WorkAuthorization, scope *agentpb.BackingChangePostgresServingAccessScope,
) (PostgresServingAccessReview, error) {
	request, attempt, err := postgrescandidateaccess.OpenAuthenticatedServingScope(scope, auth.Identity())
	if err != nil {
		return PostgresServingAccessReview{}, err
	}
	return delivery.withPostgresServingCredentials(ctx, auth, attempt, request, false, nil)
}

// PostgresServingPassword opens one current approved Attach password under
// the live VerifyServing grant and seals it to the Agent's ephemeral key.
// The private-candidate lookup and transport binding cannot authorize it.
func (delivery *PostgresCandidateCredentialDelivery) PostgresServingPassword(ctx context.Context,
	auth agentregistration.WorkAuthorization, wire *agentpb.BackingChangePostgresServingPasswordRequest,
) ([]byte, error) {
	binding, err := postgrescandidateaccess.OpenServingPasswordBinding(wire, auth.Identity())
	if err != nil {
		return nil, err
	}
	digest, err := binding.Digest()
	if err != nil {
		return nil, err
	}
	var ciphertext []byte
	_, err = delivery.withPostgresServingCredentials(
		ctx,
		auth,
		binding.Attempt,
		binding.Serving,
		false,
		func(ctx context.Context, capture postgresServingCredentialCapture, source []native.PostgresCandidateCredential) error {
			ownerRevision := capture.ownerRevisions[binding.Generation]
			if capture.reference != binding.Review || ownerRevision <= 0 {
				return invalidPostgresCandidateCredential()
			}
			slot := PostgresCandidatePasswordSlot{
				Generation:    binding.Generation,
				OwnerRevision: ownerRevision,
				ReadRevision:  capture.readRevision,
			}
			ciphertext, err = delivery.sealPassword(
				ctx,
				slot,
				capture.review.Credentials,
				source,
				binding.Recipient,
				digest,
			)
			return err
		},
	)
	if err != nil {
		clear(ciphertext)
		return nil, err
	}
	return ciphertext, nil
}

func (delivery *PostgresCandidateCredentialDelivery) withPostgresServingCredentials(
	ctx context.Context,
	auth agentregistration.WorkAuthorization,
	claimed workexecution.Attempt,
	request postgrescandidateaccess.ServingRequest,
	forProof bool,
	use func(context.Context, postgresServingCredentialCapture, []native.PostgresCandidateCredential) error,
) (PostgresServingAccessReview, error) {
	var zero PostgresServingAccessReview
	if delivery == nil || delivery.selector == nil || ctx == nil || request.Validate() != nil {
		return zero, invalidPostgresCandidateCredential()
	}
	guards, err := auth.Conditions()
	if err != nil {
		return zero, err
	}
	selector := delivery.selector
	replacement := request.Replacement
	interrupted := replacement != (postgrescandidateaccess.ServingReplacement{})
	deadline := claimed.Deadline
	if interrupted {
		deadline = replacement.ExpiresAt
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	view, err := selector.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return zero, err
	}
	if view.CurrentExecutor == interrupted || !view.ActiveAttempt ||
		!workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange ||
		view.Attempt.Attempt.StartedAt == nil {
		return zero, invalidPostgresCandidateCredential()
	}
	ref := native.AttemptRef{
		TaskID:    claimed.TaskID,
		WorkID:    claimed.WorkItemID,
		AttemptID: claimed.ID,
		Executor:  claimed.Executor,
	}
	revision, at := view.Work.ReadRevision, time.Now().UTC()
	var prepared native.PostgresServingCredentialAuthority
	switch {
	case interrupted && forProof:
		prepared, err = selector.changes.PrepareInterruptedPostgresServingProofCredentials(
			ctx,
			ref,
			revision,
			request,
			auth.Identity(),
			at,
		)
	case interrupted:
		prepared, err = selector.changes.PrepareInterruptedPostgresServingCredentials(
			ctx,
			ref,
			revision,
			request,
			auth.Identity(),
			at,
		)
	default:
		prepared, err = selector.changes.PreparePostgresServingCredentials(ctx, ref, revision, request, at)
	}
	if err != nil {
		return zero, err
	}
	defer prepared.Candidate.Access.Clear()
	replicationRecovery := interrupted && prepared.Candidate.Plan.Operation == backingchange.ChangeRuntime
	confirm := selector.changes.ConfirmGrantReplay
	if replicationRecovery {
		guards, err = keyvalue.MergeExactGuards(prepared.Candidate.Access.Conditions, guards)
		confirm = selector.changes.ConfirmInterruptedPostgresReplicationServingAccess
	} else {
		guards, err = native.JoinPostgresCredentialReadConditions(prepared.Candidate.Access.Conditions, guards)
	}
	if err != nil {
		return zero, err
	}
	if err := confirm(ctx, guards); err != nil {
		return zero, err
	}
	captured, err := projectPostgresServingCredentials(ctx, selector.identities, prepared, revision)
	if err != nil {
		return zero, err
	}
	captured.conditions = guards
	captured.replicationRecovery = replicationRecovery
	if use != nil {
		if err := use(ctx, captured, prepared.Candidate.Access.Credentials); err != nil {
			return zero, err
		}
	}
	// Proof persistence compares its own complete scope. The successful write
	// changes the checkpoint row that was required to be absent on first use.
	if !forProof {
		if err := confirm(ctx, guards); err != nil {
			return zero, err
		}
	}
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return zero, invalidPostgresCandidateCredential()
	}
	return PostgresServingAccessReview{
		Serving:   prepared.Request,
		ReviewRef: captured.reference,
		Review:    captured.review,
	}, nil
}

type postgresServingCredentialCapture struct {
	review              postgrescandidateaccess.Review
	reference           workexecution.Input
	ownerRevisions      map[postgrescandidateaccess.Generation]int64
	readRevision        int64
	conditions          []keyvalue.Condition
	replicationRecovery bool
}

func projectPostgresServingCredentials(ctx context.Context, identities postgresCandidateIdentityResolver,
	prepared native.PostgresServingCredentialAuthority, revision int64,
) (postgresServingCredentialCapture, error) {
	var zero postgresServingCredentialCapture
	if prepared.Candidate.Plan.Operation == backingchange.ChangeRuntime {
		candidate := prepared.Candidate
		access := candidate.Access
		if access.Attempt.Validate() != nil || access.GrantRevision != prepared.Request.GrantRevision ||
			access.Effect.Plan != access.Attempt.Input {
			return zero, invalidPostgresCandidateCredential()
		}
		review, owners, err := projectPostgresReviewedConsumers(
			ctx,
			identities,
			candidate.Plan.Consumers,
			access,
			revision,
		)
		if err != nil {
			return zero, err
		}
		ref, err := postgrescandidateaccess.CaptureReview(access.Effect.Plan.ID, review)
		if err != nil {
			return zero, err
		}
		return postgresServingCredentialCapture{
			review:         review,
			reference:      ref,
			ownerRevisions: owners,
			readRevision:   revision,
		}, nil
	}
	captured, err := projectPostgresCandidateCredentials(ctx, identities, prepared.Candidate, revision)
	if err != nil {
		return zero, err
	}
	approved := captured.review
	if approved.Scope != prepared.Proof.Scope || len(approved.Review.Consumers) != prepared.Proof.ConsumerCount ||
		len(approved.Review.Credentials) != prepared.Proof.CredentialsVerified {
		return zero, invalidPostgresCandidateCredential()
	}
	return postgresServingCredentialCapture{review: approved.Review, reference: approved.Scope.Review,
		ownerRevisions: captured.ownerRevisions, readRevision: revision}, nil
}
