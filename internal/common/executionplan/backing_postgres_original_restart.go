package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedPostgresOriginalRestartRequest struct {
	RetiredRevision        int64
	Original               PostgresOriginalRecoveryFence
	OriginalArtifactSHA256 string
	ObservedAt             time.Time
}

type InterruptedPostgresOriginalRestartGrant struct {
	Request       InterruptedPostgresOriginalRestartRequest
	StartRevision int64
	AdmittedAt    time.Time
	ExpiresAt     time.Time
	ReadbackOnly  bool
}

type InterruptedPostgresOriginalRestartDelivery struct {
	OriginalArtifact []byte
	Retired          InterruptedPostgresOriginalRetired
	RetiredRevision  int64
	Retirement       InterruptedPostgresOriginalRetirementGrant
	Issued           *InterruptedPostgresOriginalRestartGrant
	Policy           *InterruptedPostgresOriginalPolicyDelivery
}

func EncodeInterruptedPostgresOriginalRestartRequest(scope *agentpb.BackingChangePostgresOriginalRecoveryScope,
	request InterruptedPostgresOriginalRestartRequest,
) (*agentpb.BackingChangePostgresOriginalRestartRequest, error) {
	if !postgresRollbackWireInstant(request.ObservedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresOriginalRestartRequest{Scope: proto.CloneOf(scope),
		RetiredRevision: request.RetiredRevision, Original: encodePostgresOriginalRecoveryFence(request.Original),
		OriginalArtifactSha256: request.OriginalArtifactSHA256, CandidateAbsent: true, ObservedAtUnixNano: request.ObservedAt.UnixNano()}
	if _, _, err := OpenInterruptedPostgresOriginalRestartRequest(wire, postgresOriginalRecoveryReplacement(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedPostgresOriginalRestartRequest(wire *agentpb.BackingChangePostgresOriginalRestartRequest,
	authenticated workexecution.Identity,
) (InterruptedPostgresOriginalRecoveryScope, InterruptedPostgresOriginalRestartRequest, error) {
	var noScope InterruptedPostgresOriginalRecoveryScope
	var noRequest InterruptedPostgresOriginalRestartRequest
	if wire == nil || RejectUnknown(wire) != nil {
		return noScope, noRequest, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresOriginalRecoveryScope(wire.GetScope(), authenticated)
	if err != nil {
		return noScope, noRequest, err
	}
	fence, err := decodePostgresOriginalRecoveryFence(wire.GetOriginal())
	at := time.Unix(0, wire.GetObservedAtUnixNano()).UTC()
	if err != nil || !wire.GetCandidateAbsent() || wire.GetRetiredRevision() <= scope.StartDispatchRevision ||
		!validPostgresRollbackDigest(wire.GetOriginalArtifactSha256()) || !postgresRollbackWireInstant(at) ||
		at.Before(scope.DispatchAdmittedAt) || fence.FinishedAt.After(scope.DispatchAdmittedAt) {
		return noScope, noRequest, invalidBackingChangeDelivery()
	}
	return scope, InterruptedPostgresOriginalRestartRequest{RetiredRevision: wire.GetRetiredRevision(),
		Original: fence, OriginalArtifactSHA256: wire.GetOriginalArtifactSha256(), ObservedAt: at}, nil
}

func EncodeInterruptedPostgresOriginalRestartGrant(request *agentpb.BackingChangePostgresOriginalRestartRequest,
	revision int64, admittedAt, expiresAt time.Time, readbackOnly bool,
) (*agentpb.BackingChangePostgresOriginalRestartGrant, error) {
	if !postgresRollbackWireInstant(admittedAt) || !postgresRollbackWireInstant(expiresAt) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresOriginalRestartGrant{
		Accepted:           proto.CloneOf(request),
		StartRevision:      revision,
		AdmittedAtUnixNano: admittedAt.UnixNano(),
		ExpiresAtUnixNano:  expiresAt.UnixNano(),
		ReadbackOnly:       readbackOnly,
	}
	if _, err := OpenInterruptedPostgresOriginalRestartGrant(wire, request, postgresOriginalRecoveryReplacement(request.GetScope())); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedPostgresOriginalRestartGrant(wire *agentpb.BackingChangePostgresOriginalRestartGrant,
	expected *agentpb.BackingChangePostgresOriginalRestartRequest, authenticated workexecution.Identity,
) (InterruptedPostgresOriginalRestartGrant, error) {
	var zero InterruptedPostgresOriginalRestartGrant
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expected) {
		return zero, invalidBackingChangeDelivery()
	}
	_, request, err := OpenInterruptedPostgresOriginalRestartRequest(expected, authenticated)
	admittedAt := time.Unix(0, wire.GetAdmittedAtUnixNano()).UTC()
	expiresAt := time.Unix(0, wire.GetExpiresAtUnixNano()).UTC()
	if err != nil || wire.GetStartRevision() <= request.RetiredRevision ||
		!postgresRollbackWireInstant(admittedAt) || !postgresRollbackWireInstant(expiresAt) ||
		admittedAt.Before(request.ObservedAt) || !expiresAt.After(admittedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	return InterruptedPostgresOriginalRestartGrant{Request: request, StartRevision: wire.GetStartRevision(),
		AdmittedAt: admittedAt, ExpiresAt: expiresAt, ReadbackOnly: wire.GetReadbackOnly()}, nil
}

// OpenInterruptedPostgresOriginalRestartDelivery checks retained retirement
// evidence and the exact applied configuration before a fresh inspection or
// a read-only reconciliation of an existing start.
func OpenInterruptedPostgresOriginalRestartDelivery(
	wire *agentpb.BackingChangePostgresOriginalRestartDelivery,
	expected *agentpb.BackingChangePostgresOriginalRecoveryScope,
	bound BoundBackingChange,
	original PostgresOriginalRecoveryFence,
	authenticated workexecution.Identity,
) (InterruptedPostgresOriginalRestartDelivery, error) {
	var zero InterruptedPostgresOriginalRestartDelivery
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetRetired().GetScope(), expected) ||
		len(wire.GetOriginalAppliedArtifact()) == 0 || len(wire.GetOriginalAppliedArtifact()) > MaximumPlanBytes ||
		bound.Prior == nil || bound.VerifiedPostgresCandidate == nil {
		return zero, invalidBackingChangeDelivery()
	}
	scope, retired, err := OpenInterruptedPostgresOriginalRetiredReport(wire.GetRetired(), authenticated)
	candidate := bound.VerifiedPostgresCandidate
	digest := sha256.Sum256(wire.GetOriginalAppliedArtifact())
	if err != nil || !workexecution.SameAssignment(scope.Forward, bound.Attempt) || retired.Original != original ||
		wire.GetRetiredRevision() <= retired.Candidate.CleanupRevision ||
		retired.Candidate.ContainerID != candidate.ContainerID || retired.Candidate.VolumeID != candidate.DataVolumeID ||
		retired.Candidate.DockerName != candidate.DataDockerName || retired.Candidate.Device != candidate.DataDevice ||
		retired.Candidate.Inode != candidate.DataInode || hex.EncodeToString(digest[:]) != bound.Prior.AppliedArtifactSHA256 {
		return zero, invalidBackingChangeDelivery()
	}
	retirement, err := OpenInterruptedPostgresOriginalRetirementGrant(wire.GetRetired().GetGrant(), scope)
	if err != nil {
		return zero, err
	}
	delivery := InterruptedPostgresOriginalRestartDelivery{
		OriginalArtifact: wire.GetOriginalAppliedArtifact(), Retired: retired, RetiredRevision: wire.GetRetiredRevision(), Retirement: retirement,
	}
	if issued := wire.GetIssued(); issued != nil {
		grant, err := OpenInterruptedPostgresOriginalRestartGrant(issued, issued.GetAccepted(), authenticated)
		if err != nil || !grant.ReadbackOnly || !proto.Equal(issued.GetAccepted().GetScope(), expected) ||
			grant.Request.RetiredRevision != delivery.RetiredRevision || grant.Request.Original != original ||
			grant.Request.OriginalArtifactSHA256 != bound.Prior.AppliedArtifactSHA256 || grant.Request.ObservedAt.Before(retired.Candidate.ObservedAt) {
			return zero, invalidBackingChangeDelivery()
		}
		delivery.Issued = &grant
	}
	if policy := wire.GetPolicy(); policy != nil {
		if delivery.Issued == nil {
			return zero, invalidBackingChangeDelivery()
		}
		decoded, err := openInterruptedPostgresOriginalPolicyDelivery(
			policy,
			expected,
			authenticated,
			*bound.Prior,
			delivery,
		)
		if err != nil {
			return zero, err
		}
		delivery.Policy = &decoded
	}
	return delivery, nil
}
