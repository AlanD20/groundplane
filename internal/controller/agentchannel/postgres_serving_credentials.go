package agentchannel

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (server *Server) respondToPostgresServingAccess(stream agentpb.AgentChannel_ConnectServer, session *Session,
	generation uint64, message *agentpb.AgentMessage,
) (bool, error) {
	scope, password, proof := message.GetBackingChangePostgresServingAccessRequest(),
		message.GetBackingChangePostgresServingPasswordRequest(), message.GetBackingChangePostgresServingAccessProof()
	if scope == nil && password == nil && proof == nil {
		return false, nil
	}
	owner := server.postgresCandidateCredentials
	if owner == nil || server.backingChangeGrants == nil || server.maintenance {
		return true, postgresCandidateCredentialsUnavailable()
	}
	ctx := session.ctx
	auth, err := server.authenticatedWorkIdentity(ctx, session, generation)
	if err != nil {
		return true, err
	}
	switch {
	case scope != nil:
		request, forward, err := postgrescandidateaccess.OpenAuthenticatedServingScope(scope, auth.Identity())
		if err != nil {
			return true, err
		}
		if !postgresServingDeliveryOpen(ctx, request, forward.Deadline, time.Now()) {
			return true, postgresCandidateCredentialsUnavailable()
		}
		review, err := owner.PostgresServingAccessReview(ctx, auth, scope)
		if err != nil {
			return true, err
		}
		if review.Serving != request || !postgresServingDeliveryOpen(ctx, request, forward.Deadline, time.Now()) {
			return true, postgresCandidateCredentialsUnavailable()
		}
		reply, err := postgrescandidateaccess.EncodeServingReview(scope, review.ReviewRef, review.Review)
		if err != nil {
			return true, err
		}
		return true, stream.Send(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresServingAccessDelivery{
				BackingChangePostgresServingAccessDelivery: reply,
			}},
		)
	case password != nil:
		binding, err := postgrescandidateaccess.OpenServingPasswordBinding(password, auth.Identity())
		if err != nil {
			return true, err
		}
		if !postgresServingDeliveryOpen(ctx, binding.Serving, binding.Attempt.Deadline, time.Now()) {
			return true, postgresCandidateCredentialsUnavailable()
		}
		ciphertext, err := owner.PostgresServingPassword(ctx, auth, password)
		defer clear(ciphertext)
		if err != nil {
			return true, err
		}
		if !postgresServingDeliveryOpen(ctx, binding.Serving, binding.Attempt.Deadline, time.Now()) ||
			len(ciphertext) == 0 || len(ciphertext) > postgrescandidateaccess.MaximumPasswordCiphertextBytes {
			return true, postgresCandidateCredentialsUnavailable()
		}
		reply := &agentpb.BackingChangePostgresServingPasswordDelivery{Request: password, Ciphertext: ciphertext}
		return true, stream.Send(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresServingPasswordDelivery{
				BackingChangePostgresServingPasswordDelivery: reply,
			}},
		)
	default:
		revision, err := owner.PostgresServingAccessProof(ctx, auth, proof)
		if err != nil {
			return true, err
		}
		reply := &agentpb.BackingChangePostgresServingAccessAck{Accepted: proof, ProofRevision: revision}
		return true, stream.Send(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresServingAccessAck{
				BackingChangePostgresServingAccessAck: reply,
			}},
		)
	}
}

func postgresServingDeliveryOpen(
	ctx context.Context,
	request postgrescandidateaccess.ServingRequest,
	forwardDeadline, now time.Time,
) bool {
	deadline := forwardDeadline
	if request.Replacement != (postgrescandidateaccess.ServingReplacement{}) {
		deadline = request.Replacement.ExpiresAt
	}
	return ctx.Err() == nil && now.Before(deadline)
}
