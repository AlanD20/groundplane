package agentchannel

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/controller/backup"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type PostgresCandidateCredentialOwner interface {
	PostgresCandidateAccessReview(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresAccessReviewRequest,
	) ([]byte, error)
	PostgresCandidatePassword(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresPasswordRequest,
	) ([]byte, error)
	PostgresCandidateAccessProof(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresAccessProofRequest,
	) ([]byte, int64, error)
	PostgresServingAccessReview(context.Context, agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresServingAccessScope) (backup.PostgresServingAccessReview, error)
	PostgresServingPassword(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresServingPasswordRequest,
	) ([]byte, error)
	PostgresServingAccessProof(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresServingAccessProof,
	) (int64, error)
}

func (server *Server) ConfigurePostgresCandidateCredentials(owner PostgresCandidateCredentialOwner) error {
	if server == nil || owner == nil || server.postgresCandidateCredentials != nil {
		return postgresCandidateCredentialsUnavailable()
	}
	server.postgresCandidateCredentials = owner
	return nil
}

func (server *Server) respondToPostgresCandidateCredentials(stream agentpb.AgentChannel_ConnectServer, session *Session,
	generation uint64, message *agentpb.AgentMessage,
) (bool, error) {
	review, password := message.GetBackingChangePostgresAccessReviewRequest(), message.GetBackingChangePostgresPasswordRequest()
	proof := message.GetBackingChangePostgresAccessProofRequest()
	if review == nil && password == nil && proof == nil {
		return server.respondToPostgresServingAccess(stream, session, generation, message)
	}
	if server.postgresCandidateCredentials == nil || server.backingChangeGrants == nil || server.maintenance {
		return true, postgresCandidateCredentialsUnavailable()
	}
	auth, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, err
	}
	if review != nil {
		payload, err := server.postgresCandidateCredentials.PostgresCandidateAccessReview(session.ctx, auth, review)
		if err != nil {
			return true, err
		}
		reply := &agentpb.BackingChangePostgresAccessReviewDelivery{Request: review, Review: payload}
		return true, stream.Send(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresAccessReviewDelivery{
				BackingChangePostgresAccessReviewDelivery: reply,
			}},
		)
	}
	if proof != nil {
		raw, revision, err := server.postgresCandidateCredentials.PostgresCandidateAccessProof(session.ctx, auth, proof)
		if err != nil {
			return true, err
		}
		reply := &agentpb.BackingChangePostgresAccessProofAck{Request: proof, Proof: raw, ProofRevision: revision}
		return true, stream.Send(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresAccessProofAck{
				BackingChangePostgresAccessProofAck: reply,
			}},
		)
	}
	return true, server.sendPostgresCandidatePassword(stream, session.ctx, auth, password)
}

func (server *Server) sendPostgresCandidatePassword(stream agentpb.AgentChannel_ConnectServer, ctx context.Context,
	auth agentregistration.WorkAuthorization, request *agentpb.BackingChangePostgresPasswordRequest,
) error {
	ciphertext, err := server.postgresCandidateCredentials.PostgresCandidatePassword(ctx, auth, request)
	defer clear(ciphertext)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ciphertext) == 0 || len(ciphertext) > postgrescandidateaccess.MaximumPasswordCiphertextBytes ||
		!time.Now().Before(request.GetCandidate().GetScope().GetAttempt().GetDeadline().AsTime()) {
		return postgresCandidateCredentialsUnavailable()
	}
	reply := &agentpb.BackingChangePostgresPasswordDelivery{Request: request, Ciphertext: ciphertext}
	return stream.Send(
		&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresPasswordDelivery{
			BackingChangePostgresPasswordDelivery: reply,
		}},
	)
}

func postgresCandidateCredentialsUnavailable() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL candidate credentials are unavailable on this channel")
}
