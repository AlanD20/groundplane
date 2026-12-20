package agent

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const postgresCandidateReviewKind = "postgres_candidate_access_review"
const postgresCandidatePasswordKind = "postgres_candidate_password"

type postgresCandidateAccess struct {
	scope  postgrescandidateaccess.Scope
	plan   postgrescandidateaccess.Plan
	review postgrescandidateaccess.Review
	use    postgrescandidateaccess.UseCredential
}

func (exchange *nativeExchange) postgresCandidateAccess(
	ctx context.Context,
	plan backingchange.Plan,
	started workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	observation executionplan.PostgresRecoveryObservation,
) (postgresCandidateAccess, error) {
	var zero postgresCandidateAccess
	scope, err := backingChangeCandidateScope(ctx, started, effect, revision)
	if err != nil {
		return zero, err
	}
	request := &agentpb.BackingChangePostgresAccessReviewRequest{
		Scope:                      scope,
		CandidateContainerId:       observation.ContainerID,
		CandidateStartedAtUnixNano: observation.StartedAt.UnixNano(),
	}
	route, err := postgrescandidateaccess.ReviewRequestRoute(request)
	if err != nil {
		return zero, err
	}
	bounded, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	response, err := exchange.request(
		bounded,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresAccessReviewRequest{
			BackingChangePostgresAccessReviewRequest: request,
		}},
		scope.GetAttempt(),
		postgresCandidateReviewKind,
		route,
	)
	if err != nil {
		return zero, err
	}
	review, err := postgrescandidateaccess.OpenReviewDelivery(
		response.GetBackingChangePostgresAccessReviewDelivery(),
		request,
	)
	if err != nil {
		return zero, err
	}
	approved, err := postgrescandidateaccess.Open(plan, started, effect, review.Scope, review.Review)
	if err != nil {
		return zero, err
	}
	use := func(ctx context.Context, generation postgrescandidateaccess.Generation, consume func([]byte) error) error {
		if !slices.ContainsFunc(review.Review.Credentials, func(credential postgrescandidateaccess.Credential) bool {
			return credential.Generation == generation
		}) {
			return invalidPostgresCandidatePassword()
		}
		return exchange.usePostgresCandidatePassword(ctx, started, request, review.Scope.Review, generation, consume)
	}
	return postgresCandidateAccess{scope: review.Scope, plan: approved, review: review.Review, use: use}, nil
}

func (exchange *nativeExchange) usePostgresCandidatePassword(ctx context.Context, started workexecution.Attempt,
	candidate *agentpb.BackingChangePostgresAccessReviewRequest, review workexecution.Input,
	generation postgrescandidateaccess.Generation, consume func([]byte) error,
) error {
	if ctx == nil || consume == nil || started.StartedAt == nil || started.FinishedAt != nil {
		return invalidPostgresCandidatePassword()
	}
	ephemeral, err := ageinfra.GenerateKeypair()
	if err != nil {
		return err
	}
	reviewDigest, err := hex.DecodeString(review.SHA256)
	if err != nil {
		return invalidPostgresCandidatePassword()
	}
	factsDigest, err := hex.DecodeString(generation.CiphertextSHA256)
	if err != nil {
		return invalidPostgresCandidatePassword()
	}
	request := &agentpb.BackingChangePostgresPasswordRequest{
		Candidate: candidate, Review: &agentpb.WorkInputReference{InputId: review.ID, Sha256: reviewDigest},
		CredentialAttachId: generation.AttachID, FactsRevision: generation.Revision, FactsCiphertextSha256: factsDigest,
		Recipient: ephemeral.Recipient,
	}
	_, _, binding, err := postgrescandidateaccess.PasswordRequestBinding(request)
	if err != nil {
		return err
	}
	bounded, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	response, err := exchange.request(
		bounded,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresPasswordRequest{
			BackingChangePostgresPasswordRequest: request,
		}},
		candidate.GetScope().GetAttempt(),
		postgresCandidatePasswordKind,
		hex.EncodeToString(binding[:]),
	)
	if err != nil {
		return err
	}
	wire := response.GetBackingChangePostgresPasswordDelivery()
	defer clear(wire.GetCiphertext())
	return usePostgresCandidatePasswordEnvelope(bounded, request, wire, ephemeral, binding, consume)
}

func usePostgresCandidatePasswordEnvelope(ctx context.Context, request *agentpb.BackingChangePostgresPasswordRequest,
	wire *agentpb.BackingChangePostgresPasswordDelivery, ephemeral ageinfra.Keypair, binding [sha256.Size]byte,
	consume func([]byte) error,
) error {
	if wire == nil || !proto.Equal(wire.GetRequest(), request) || len(wire.GetCiphertext()) == 0 ||
		len(wire.GetCiphertext()) > postgrescandidateaccess.MaximumPasswordCiphertextBytes {
		return invalidPostgresCandidatePassword()
	}
	return openPostgresPasswordEnvelope(ctx, wire.GetCiphertext(), ephemeral, binding, consume)
}

func openPostgresPasswordEnvelope(ctx context.Context, ciphertext []byte, ephemeral ageinfra.Keypair,
	binding [sha256.Size]byte, consume func([]byte) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	plaintext, err := ageinfra.Decrypt(ephemeral.Identity, ciphertext)
	defer clear(plaintext)
	if err != nil || len(plaintext) <= len(binding) ||
		subtle.ConstantTimeCompare(plaintext[:len(binding)], binding[:]) != 1 ||
		!postgrescandidateaccess.ValidGeneratedPassword(plaintext[len(binding):]) {
		return invalidPostgresCandidatePassword()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return consume(plaintext[len(binding):])
}

func invalidPostgresCandidatePassword() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL candidate password delivery differs from its current protected grant",
	)
}
