package postgrescandidateaccess

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ServingRequest is restricted to the acknowledged consumer endpoint and its
// separate VerifyServing effect.
type ServingRequest struct {
	GrantRevision int64                                    `json:"grant_revision"`
	EndpointProof workexecution.Input                      `json:"endpoint_proof"`
	Observation   executionplan.PostgresServingObservation `json:"observation"`
	Replacement   ServingReplacement                       `json:"replacement,omitzero"`
}

// ServingReplacement binds a read-only probe to the current replacement
// executor and the exact durable authorization that allows it to probe.
type ServingReplacement struct {
	Identity              workexecution.Identity `json:"identity"`
	AuthorizationRevision int64                  `json:"authorization_revision"`
	ExpiresAt             time.Time              `json:"expires_at"`
}

func (replacement ServingReplacement) matchesForward(forward workexecution.Identity) bool {
	return forward.Validate() == nil && forward.Executor == workexecution.Agent &&
		replacement.Identity.HostID == forward.HostID && replacement.Identity.Generation > forward.Generation
}

func (request ServingRequest) matchesForwardAttempt(forward workexecution.Attempt) bool {
	if request.Replacement == (ServingReplacement{}) {
		return true
	}
	started := request.Observation.Candidate.StartedAt
	// A replacement can verify a boot admitted after the original attempt
	// expired. The Controller separately binds that process to the exact
	// stored operation-specific Start and VerifyServing authorization.
	return request.Replacement.matchesForward(forward.Executor) && !started.Before(forward.AssignedAt) &&
		started.Before(request.Replacement.ExpiresAt)
}

// ServingTarget identifies one expected read-only authentication check.
type ServingTarget struct {
	Generation Generation
	Role       string
	Database   string
}

func ServingTargets(review Review) ([]ServingTarget, error) {
	if err := validateReview(review); err != nil {
		return nil, err
	}
	databases := make(map[string]string, len(review.Credentials))
	for _, credential := range review.Credentials {
		databases[credential.Generation.AttachID] = credential.Database
	}
	targets := make([]ServingTarget, 0, len(review.Credentials))
	for _, credential := range review.Credentials {
		if credential.Database != "" &&
			(review.SelectedDatabase == "" || credential.Database == review.SelectedDatabase) {
			targets = append(targets, ServingTarget{credential.Generation, credential.Role, credential.Database})
		}
		for _, grant := range credential.GrantAttachIDs {
			targets = append(targets, ServingTarget{credential.Generation, credential.Role, databases[grant]})
		}
	}
	return targets, nil
}

func ServingTargetsDigest(targets []ServingTarget) (string, error) {
	raw, err := json.Marshal(targets)
	if err != nil {
		return "", invalidReview()
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

// ServingAccessProof is non-secret evidence of the exact reviewed SQL checks.
type ServingAccessProof struct {
	EndpointProof workexecution.Input
	Review        workexecution.Input
	Serving       executionplan.PostgresServingObservation
	ChecksSHA256  string
	CheckCount    int
}

func (proof ServingAccessProof) Validate(request ServingRequest, at, deadline time.Time) error {
	matrix := workexecution.Input{ID: proof.Review.ID, SHA256: proof.ChecksSHA256}
	if request.Validate() != nil || proof.Review.Validate() != nil || matrix.Validate() != nil ||
		proof.CheckCount <= 0 || proof.EndpointProof != request.EndpointProof || proof.Serving.Validate() != nil ||
		proof.Serving.Candidate != request.Observation.Candidate || proof.Serving.ServerVersion != request.Observation.ServerVersion ||
		!proof.Serving.PostmasterStartedAt.Equal(request.Observation.PostmasterStartedAt) ||
		proof.Serving.ObservedAt.Before(request.Observation.ObservedAt) ||
		proof.Serving.ObservedAt.After(at) || !proof.Serving.ObservedAt.Before(deadline) ||
		request.Replacement != (ServingReplacement{}) && !at.Before(request.Replacement.ExpiresAt) {
		return invalidReview()
	}
	return nil
}

func (request ServingRequest) Validate() error {
	if request.GrantRevision <= 0 || request.EndpointProof.Validate() != nil || request.Observation.Validate() != nil {
		return invalidReview()
	}
	replacement := request.Replacement
	if replacement != (ServingReplacement{}) &&
		(replacement.Identity.Validate() != nil || replacement.Identity.Executor != workexecution.Agent ||
			replacement.AuthorizationRevision <= request.GrantRevision || replacement.ExpiresAt.UnixNano() <= 0 ||
			replacement.ExpiresAt.Location() != time.UTC || !time.Unix(0, replacement.ExpiresAt.UnixNano()).Equal(replacement.ExpiresAt) ||
			!request.Observation.ObservedAt.Before(replacement.ExpiresAt)) {
		return invalidReview()
	}
	return nil
}

// ServingPasswordBinding authenticates the exact serving-stage request inside
// its encrypted delivery. The digest domain is distinct from private-candidate
// credential transport, and it includes the ephemeral recipient.
type ServingPasswordBinding struct {
	Attempt    workexecution.Attempt
	Serving    ServingRequest
	Review     workexecution.Input
	Generation Generation
	Recipient  string
}

func (binding ServingPasswordBinding) Digest() ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	attempt := binding.Attempt
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.FinishedAt != nil ||
		binding.Serving.Validate() != nil ||
		binding.Review.Validate() != nil ||
		!validGeneration(binding.Generation) ||
		len(binding.Recipient) != 62 ||
		!strings.HasPrefix(binding.Recipient, "age1") {
		return zero, invalidReview()
	}
	domain := "groundplane/postgres-serving-access/v1/password\x00"
	if binding.Serving.Replacement != (ServingReplacement{}) {
		if !binding.Serving.matchesForwardAttempt(attempt) {
			return zero, invalidReview()
		}
		domain = "groundplane/postgres-serving-access/v1/interrupted-password\x00"
	}
	// Start and terminal timestamps are not part of the immutable wire attempt.
	binding.Attempt.StartedAt = nil
	raw, err := json.Marshal(binding)
	if err != nil {
		return zero, invalidReview()
	}
	return sha256.Sum256(append([]byte(domain), raw...)), nil
}
