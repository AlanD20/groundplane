package postgrescandidateaccess

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func OpenServingScope(scope *agentpb.BackingChangePostgresServingAccessScope) (ServingRequest, error) {
	var zero ServingRequest
	report := scope.GetObserved()
	if report.GetAttempt() == nil || executionplan.RejectUnknown(scope) != nil {
		return zero, invalidReview()
	}
	started, err := executionplan.DecodeStartedBackingPostgresCandidate(report.GetStarted())
	if err != nil {
		return zero, err
	}
	request := ServingRequest{
		GrantRevision: report.GetGrantRevision(),
		EndpointProof: wireReference(scope.GetEndpointProof()),
		Observation: executionplan.PostgresServingObservation{
			Candidate:           started,
			ServerVersion:       report.GetServerVersion(),
			PostmasterStartedAt: time.Unix(0, report.GetPostmasterStartedAtUnixNano()).UTC(),
			ObservedAt:          time.Unix(0, report.GetObservedAtUnixNano()).UTC(),
		},
	}
	if wire := scope.GetReplacement(); wire != nil {
		request.Replacement = ServingReplacement{
			Identity: workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetHostId(),
				AgentID: wire.GetAgentId(), Generation: wire.GetGeneration()},
			AuthorizationRevision: wire.GetAuthorizationRevision(),
			ExpiresAt:             time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
		}
		if !request.Replacement.matchesForward(servingForwardIdentity(report.GetAttempt())) {
			return zero, invalidReview()
		}
	}
	return request, request.Validate()
}

// OpenAuthenticatedServingScope keeps the original attempt as the data owner
// while requiring the current Agent to match the separately declared authority.
// The caller must compare replacement claims with its durable authorization.
func OpenAuthenticatedServingScope(scope *agentpb.BackingChangePostgresServingAccessScope,
	authenticated workexecution.Identity,
) (ServingRequest, workexecution.Attempt, error) {
	request, err := OpenServingScope(scope)
	if err != nil {
		return ServingRequest{}, workexecution.Attempt{}, err
	}
	wire := scope.GetObserved().GetAttempt()
	owner := authenticated
	if replacement := request.Replacement; replacement != (ServingReplacement{}) {
		if authenticated != replacement.Identity {
			return ServingRequest{}, workexecution.Attempt{}, invalidReview()
		}
		owner = servingForwardIdentity(wire)
	}
	forward, err := workexecution.DecodeAgentAttempt(wire, owner)
	if err != nil || forward.Direction != workexecution.Forward || !request.matchesForwardAttempt(forward) {
		return ServingRequest{}, workexecution.Attempt{}, invalidReview()
	}
	return request, forward, nil
}

func servingForwardIdentity(wire *agentpb.WorkAttemptIdentity) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetHostId(),
		AgentID: wire.GetAgentId(), Generation: wire.GetExecutorGeneration()}
}

func EncodeServingReplacement(replacement ServingReplacement) *agentpb.BackingChangePostgresServingReplacement {
	if replacement == (ServingReplacement{}) {
		return nil
	}
	identity := replacement.Identity
	return &agentpb.BackingChangePostgresServingReplacement{HostId: identity.HostID, AgentId: identity.AgentID,
		Generation: identity.Generation, AuthorizationRevision: replacement.AuthorizationRevision,
		ExpiresAtUnixNano: replacement.ExpiresAt.UnixNano()}
}

func EncodeServingReference(reference workexecution.Input) *agentpb.WorkInputReference {
	raw, _ := hex.DecodeString(reference.SHA256)
	return &agentpb.WorkInputReference{InputId: reference.ID, Sha256: raw}
}

func ServingRequestRoute(kind string, wire proto.Message) (string, error) {
	scope, ok := wire.(*agentpb.BackingChangePostgresServingAccessScope)
	if !ok {
		switch request := wire.(type) {
		case *agentpb.BackingChangePostgresServingPasswordRequest:
			scope = request.GetScope()
		case *agentpb.BackingChangePostgresServingAccessProof:
			scope = request.GetScope()
		}
	}
	if _, err := OpenServingScope(scope); err != nil || executionplan.RejectUnknown(wire) != nil {
		return "", invalidReview()
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil || len(raw) > 4096 {
		return "", invalidReview()
	}
	digest := sha256.Sum256(append([]byte("groundplane/postgres-serving-access/v1/"+kind+"\x00"), raw...))
	return hex.EncodeToString(digest[:]), nil
}

func EncodeServingReview(scope *agentpb.BackingChangePostgresServingAccessScope, reference workexecution.Input,
	review Review,
) (*agentpb.BackingChangePostgresServingAccessDelivery, error) {
	sealed, err := CaptureReview(reference.ID, review)
	if err != nil || sealed != reference {
		return nil, invalidReview()
	}
	raw, err := json.Marshal(review)
	if err != nil || len(raw) > MaximumReviewBytes {
		return nil, invalidReview()
	}
	return &agentpb.BackingChangePostgresServingAccessDelivery{
		Request:        scope,
		Review:         EncodeServingReference(reference),
		ReviewedAccess: raw,
	}, nil
}

func OpenServingReview(delivery *agentpb.BackingChangePostgresServingAccessDelivery,
	scope *agentpb.BackingChangePostgresServingAccessScope,
) (Review, workexecution.Input, error) {
	var review Review
	raw := delivery.GetReviewedAccess()
	reference := wireReference(delivery.GetReview())
	if delivery == nil || executionplan.RejectUnknown(delivery) != nil || !proto.Equal(scope, delivery.GetRequest()) ||
		len(raw) == 0 || len(raw) > MaximumReviewBytes || json.Unmarshal(raw, &review) != nil {
		return Review{}, workexecution.Input{}, invalidReview()
	}
	canonical, err := EncodeServingReview(scope, reference, review)
	if err != nil || !bytes.Equal(raw, canonical.GetReviewedAccess()) {
		return Review{}, workexecution.Input{}, invalidReview()
	}
	return review, reference, nil
}

func OpenServingPasswordBinding(wire *agentpb.BackingChangePostgresServingPasswordRequest,
	identity workexecution.Identity,
) (ServingPasswordBinding, error) {
	request, attempt, err := OpenAuthenticatedServingScope(wire.GetScope(), identity)
	if err != nil || executionplan.RejectUnknown(wire) != nil {
		return ServingPasswordBinding{}, invalidReview()
	}
	binding := ServingPasswordBinding{Attempt: attempt, Serving: request, Review: wireReference(wire.GetReview()),
		Generation: Generation{AttachID: wire.GetCredentialAttachId(), Revision: wire.GetFactsRevision(),
			CiphertextSHA256: hex.EncodeToString(wire.GetFactsCiphertextSha256())}, Recipient: wire.GetRecipient()}
	_, err = binding.Digest()
	return binding, err
}

func OpenServingAccessProof(wire *agentpb.BackingChangePostgresServingAccessProof,
) (ServingRequest, ServingAccessProof, error) {
	request, err := OpenServingScope(wire.GetScope())
	if err != nil || executionplan.RejectUnknown(wire) != nil ||
		wire.GetCheckCount() > maximumConsumers*(maximumGrants+1) {
		return ServingRequest{}, ServingAccessProof{}, invalidReview()
	}
	proof := ServingAccessProof{EndpointProof: request.EndpointProof, Review: wireReference(wire.GetReview()),
		Serving: request.Observation, CheckCount: int(wire.GetCheckCount()), ChecksSHA256: hex.EncodeToString(wire.GetChecksSha256())}
	proof.Serving.ObservedAt = time.Unix(0, wire.GetReobservedAtUnixNano()).UTC()
	return request, proof, nil
}
