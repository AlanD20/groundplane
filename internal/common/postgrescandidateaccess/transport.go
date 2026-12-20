package postgrescandidateaccess

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const MaximumReviewBytes = 16 * 1024
const MaximumPasswordCiphertextBytes = 1024

type BoundReview struct {
	Scope  Scope
	Review Review
}

func ReviewRequestRoute(request *agentpb.BackingChangePostgresAccessReviewRequest) (string, error) {
	launch := request.GetScope()
	if request == nil || !launch.GetLookup() || launch.GetEffectSequence() != 1 || launch.GetGrantRevision() <= 0 ||
		launch.GetAttempt() == nil || request.GetCandidateStartedAtUnixNano() <= 0 ||
		!validContainerID(request.GetCandidateContainerId()) || len(request.ProtoReflect().GetUnknown()) != 0 ||
		len(launch.ProtoReflect().GetUnknown()) != 0 {
		return "", invalidReview()
	}
	digest, err := credentialRequestDigest("review", request)
	return hex.EncodeToString(digest[:]), err
}

func MatchesReviewRequest(scope Scope, request *agentpb.BackingChangePostgresAccessReviewRequest) bool {
	if _, err := ReviewRequestRoute(request); err != nil {
		return false
	}
	launch := request.GetScope()
	attempt := launch.GetAttempt()
	return scope.TaskID == attempt.GetTaskId() && scope.AttemptID == attempt.GetAttemptId() &&
		scope.HostID == attempt.GetHostId() && scope.ContainerID == request.GetCandidateContainerId() &&
		scope.ContainerStartedAtUnixNano == request.GetCandidateStartedAtUnixNano() &&
		scope.GrantRevision == launch.GetGrantRevision() && scope.Plan == wireReference(attempt.GetInput())
}

func EncodeReviewDelivery(
	request *agentpb.BackingChangePostgresAccessReviewRequest,
	bound BoundReview,
) ([]byte, error) {
	reference, err := CaptureReview(bound.Scope.Review.ID, bound.Review)
	if err != nil || reference != bound.Scope.Review || !MatchesReviewRequest(bound.Scope, request) {
		return nil, invalidReview()
	}
	raw, err := json.Marshal(bound)
	if err != nil || len(raw) > MaximumReviewBytes {
		return nil, invalidReview()
	}
	return raw, nil
}

func OpenReviewDelivery(
	delivery *agentpb.BackingChangePostgresAccessReviewDelivery,
	request *agentpb.BackingChangePostgresAccessReviewRequest,
) (BoundReview, error) {
	var bound BoundReview
	raw := delivery.GetReview()
	if delivery == nil || len(delivery.ProtoReflect().GetUnknown()) != 0 ||
		!proto.Equal(delivery.GetRequest(), request) ||
		len(raw) == 0 ||
		len(raw) > MaximumReviewBytes ||
		json.Unmarshal(raw, &bound) != nil {
		return BoundReview{}, invalidReview()
	}
	canonical, err := EncodeReviewDelivery(request, bound)
	if err != nil || !bytes.Equal(canonical, raw) {
		return BoundReview{}, invalidReview()
	}
	return bound, nil
}

func PasswordRequestBinding(
	request *agentpb.BackingChangePostgresPasswordRequest,
) (Generation, workexecution.Input, [sha256.Size]byte, error) {
	var empty [sha256.Size]byte
	_, err := ReviewRequestRoute(request.GetCandidate())
	if request == nil || err != nil || len(request.ProtoReflect().GetUnknown()) != 0 ||
		len(request.GetRecipient()) != 62 || !strings.HasPrefix(request.GetRecipient(), "age1") {
		return Generation{}, workexecution.Input{}, empty, invalidReview()
	}
	generation := Generation{AttachID: request.GetCredentialAttachId(), Revision: request.GetFactsRevision(),
		CiphertextSHA256: hex.EncodeToString(request.GetFactsCiphertextSha256())}
	review := wireReference(request.GetReview())
	if !validGeneration(generation) || review.Validate() != nil {
		return Generation{}, workexecution.Input{}, empty, invalidReview()
	}
	digest, err := credentialRequestDigest("password", request)
	return generation, review, digest, err
}

func credentialRequestDigest(kind string, value proto.Message) ([sha256.Size]byte, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(value)
	if err != nil || len(raw) == 0 || len(raw) > 4096 {
		return [sha256.Size]byte{}, invalidReview()
	}
	framed := append([]byte("groundplane/postgres-candidate-access/v1/"+kind+"\x00"), raw...)
	return sha256.Sum256(framed), nil
}

func wireReference(value *agentpb.WorkInputReference) workexecution.Input {
	if value == nil || len(value.ProtoReflect().GetUnknown()) != 0 {
		return workexecution.Input{}
	}
	return workexecution.Input{ID: value.GetInputId(), SHA256: hex.EncodeToString(value.GetSha256())}
}
