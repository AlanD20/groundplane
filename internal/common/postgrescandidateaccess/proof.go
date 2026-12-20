package postgrescandidateaccess

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/AlanD20/groundplane/proto/agentpb"
)

const MaximumProofBytes = 1024

func ValidateProof(proof Proof, request *agentpb.BackingChangePostgresAccessReviewRequest) error {
	digest, err := hex.DecodeString(proof.CatalogSHA256)
	if !MatchesReviewRequest(proof.Scope, request) || proof.Scope.Review.Validate() != nil ||
		proof.ConsumerCount < 0 || proof.ConsumerCount > maximumConsumers ||
		proof.CredentialsVerified < 0 || proof.CredentialsVerified > proof.ConsumerCount ||
		err != nil || len(digest) != sha256.Size || [sha256.Size]byte(digest) == ([sha256.Size]byte{}) ||
		proof.CatalogSHA256 != strings.ToLower(proof.CatalogSHA256) {
		return invalidReview()
	}
	return nil
}

func EncodeProof(proof Proof, request *agentpb.BackingChangePostgresAccessReviewRequest) ([]byte, error) {
	if err := ValidateProof(proof, request); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(proof)
	if err != nil || len(raw) > MaximumProofBytes {
		return nil, invalidReview()
	}
	return raw, nil
}

func OpenProof(raw []byte, request *agentpb.BackingChangePostgresAccessReviewRequest) (Proof, error) {
	var proof Proof
	if len(raw) == 0 || len(raw) > MaximumProofBytes || json.Unmarshal(raw, &proof) != nil {
		return Proof{}, invalidReview()
	}
	canonical, err := EncodeProof(proof, request)
	if err != nil || !bytes.Equal(canonical, raw) {
		return Proof{}, invalidReview()
	}
	return proof, nil
}

func AccessProofRequestRoute(request *agentpb.BackingChangePostgresAccessProofRequest) (string, error) {
	if request == nil || len(request.ProtoReflect().GetUnknown()) != 0 {
		return "", invalidReview()
	}
	if _, err := ReviewRequestRoute(request.GetCandidate()); err != nil {
		return "", err
	}
	switch action := request.GetAction().(type) {
	case *agentpb.BackingChangePostgresAccessProofRequest_Lookup:
		if !action.Lookup {
			return "", invalidReview()
		}
	case *agentpb.BackingChangePostgresAccessProofRequest_Record:
		if _, err := OpenProof(action.Record, request.GetCandidate()); err != nil {
			return "", err
		}
	default:
		return "", invalidReview()
	}
	digest, err := credentialRequestDigest("access-proof", request)
	return hex.EncodeToString(digest[:]), err
}
