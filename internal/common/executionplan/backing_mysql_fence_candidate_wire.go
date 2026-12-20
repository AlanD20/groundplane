package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const maximumMySQLFenceReceiptBytes = 4096

type MySQLFenceCandidateEvidence struct {
	GrantedAt         time.Time
	Verified          backingchange.Receipt
	Dormant           DormantBackingCandidate
	Launch            *agentpb.BackingChangeCandidateLaunch
	Loader            MySQLLoaderObservation
	Shutdown          *agentpb.BackingChangeMySQLShutdownIntent
	Stopped           *agentpb.BackingChangeMySQLCleanStop
	Transfer          *agentpb.BackingChangeMySQLTransferIntent
	Adopted           *agentpb.BackingChangeMySQLTransferred
	CertificateSHA256 [sha256.Size]byte
	ReviewedConsumers []MySQLFenceConsumer
}

type MySQLFenceConsumer struct {
	AttachID, TenantID, ProjectID, EnvironmentID, ServiceID string
}

func EncodeMySQLFenceCandidateRequest(attempt workexecution.Attempt, effect backingchange.Effect, revision int64) (
	*agentpb.BackingChangeMySQLFenceCandidateRequest, error,
) {
	if attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		effect.Plan != attempt.Input || effect.Sequence != 2 || effect.Step != backingchange.FenceOriginal ||
		effect.After.Validate() != nil || revision <= 0 {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(effect)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	return &agentpb.BackingChangeMySQLFenceCandidateRequest{
		Attempt:       identity,
		GrantRevision: revision,
		EffectSha256:  digest[:],
	}, nil
}

// MySQLFenceCandidateRoute matches a reply to the pending read without
// trusting its attempt, which the authenticated stream validates separately.
func MySQLFenceCandidateRoute(scope *agentpb.BackingChangeMySQLFenceCandidateRequest) (string, error) {
	if scope.GetAttempt() == nil || RejectUnknown(scope) != nil || scope.GetGrantRevision() <= 0 ||
		!nonzeroMySQLDigest(scope.GetEffectSha256()) {
		return "", invalidBackingChangeDelivery()
	}
	return strconv.FormatInt(scope.GetGrantRevision(), 10) + "/" + hex.EncodeToString(scope.GetEffectSha256()), nil
}

func EncodeMySQLFenceCandidateDelivery(
	scope *agentpb.BackingChangeMySQLFenceCandidateRequest,
	attempt workexecution.Attempt,
	fence backingchange.Effect,
	fenceRevision int64,
	proof MySQLFenceCandidateEvidence,
) (*agentpb.BackingChangeMySQLFenceCandidateDelivery, error) {
	original, err := EncodeMySQLFenceCandidateRequest(attempt, fence, fenceRevision)
	if err != nil || !proto.Equal(scope, original) || proof.GrantedAt.IsZero() ||
		proof.GrantedAt.Before(*attempt.StartedAt) || !proof.GrantedAt.Before(attempt.Deadline) {
		return nil, invalidBackingChangeDelivery()
	}
	verified, err := json.Marshal(proof.Verified)
	if err != nil || len(verified) > maximumMySQLFenceReceiptBytes {
		return nil, invalidBackingChangeDelivery()
	}
	loader, err := EncodeMySQLLoaderObservation(proof.Loader)
	if err != nil {
		return nil, err
	}
	observed := &agentpb.BackingChangeMySQLFenceCandidateDelivery{
		Scope: proto.CloneOf(scope), GrantedAt: timestamppb.New(proof.GrantedAt), VerifiedCandidateReceipt: verified,
		Dormant: EncodeDormantBackingCandidate(proof.Dormant), Launch: proto.CloneOf(proof.Launch), Loader: loader,
		Shutdown: proto.CloneOf(proof.Shutdown), Stopped: proto.CloneOf(proof.Stopped),
		Transfer: proto.CloneOf(proof.Transfer), Adopted: proto.CloneOf(proof.Adopted),
	}
	if proof.CertificateSHA256 != ([sha256.Size]byte{}) {
		observed.CertificateSha256 = bytes.Clone(proof.CertificateSHA256[:])
	}
	for _, consumer := range proof.ReviewedConsumers {
		observed.ReviewedConsumers = append(observed.ReviewedConsumers, &agentpb.BackingChangeMySQLFenceConsumer{
			AttachId: consumer.AttachID, TenantId: consumer.TenantID, ProjectId: consumer.ProjectID,
			EnvironmentId: consumer.EnvironmentID, ServiceId: consumer.ServiceID,
		})
	}
	if err := validateMySQLFenceCandidateWire(observed); err != nil {
		return nil, err
	}
	return observed, nil
}

// OpenMySQLFenceCandidateDelivery independently verifies the delivered
// candidate against the locally held sealed assignment and granted effect.
// It provides read-only evidence and does not authorize either fence action.
func OpenMySQLFenceCandidateDelivery(wire *agentpb.BackingChangeMySQLFenceCandidateDelivery, bound BoundBackingChange,
	started workexecution.Attempt, fence backingchange.Effect, revision int64, at time.Time,
) (MySQLFenceCandidateEvidence, error) {
	var zero MySQLFenceCandidateEvidence
	if err := validateMySQLFenceCandidateWire(wire); err != nil {
		return zero, err
	}
	scope, err := EncodeMySQLFenceCandidateRequest(started, fence, revision)
	if err != nil || !proto.Equal(wire.GetScope(), scope) || !workexecution.SameAssignment(bound.Attempt, started) ||
		!at.Before(started.Deadline) || at.Before(wire.GetGrantedAt().AsTime()) {
		return zero, invalidBackingChangeDelivery()
	}
	granted := wire.GetGrantedAt().AsTime().UTC()
	if granted.Before(*started.StartedAt) || !granted.Before(started.Deadline) {
		return zero, invalidBackingChangeDelivery()
	}
	var verified backingchange.Receipt
	raw := wire.GetVerifiedCandidateReceipt()
	if json.Unmarshal(raw, &verified) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, err := json.Marshal(verified)
	if err != nil || !bytes.Equal(canonical, raw) ||
		validateMySQLFenceProgress(bound, started, fence, revision, verified) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	dormant, err := DecodeDormantBackingCandidate(wire.GetDormant())
	if err != nil {
		return zero, err
	}
	loader, err := DecodeMySQLLoaderObservation(wire.GetLoader())
	if err != nil {
		return zero, err
	}
	proof := MySQLFenceCandidateEvidence{
		GrantedAt: granted,
		Verified:  verified,
		Dormant:   dormant,
		Launch:    wire.GetLaunch(),
		Loader:    loader,
		Shutdown:  wire.GetShutdown(),
		Stopped:   wire.GetStopped(),
		Transfer:  wire.GetTransfer(),
		Adopted:   wire.GetAdopted(),
	}
	copy(proof.CertificateSHA256[:], wire.GetCertificateSha256())
	for _, consumer := range wire.GetReviewedConsumers() {
		proof.ReviewedConsumers = append(proof.ReviewedConsumers, MySQLFenceConsumer{
			AttachID: consumer.GetAttachId(), TenantID: consumer.GetTenantId(), ProjectID: consumer.GetProjectId(),
			EnvironmentID: consumer.GetEnvironmentId(), ServiceID: consumer.GetServiceId(),
		})
	}
	if err := validateMySQLFenceCandidateProof(bound, started, proof); err != nil {
		return zero, err
	}
	return proof, nil
}

func validateMySQLFenceCandidateWire(wire *agentpb.BackingChangeMySQLFenceCandidateDelivery) error {
	if wire == nil || RejectUnknown(wire) != nil || wire.GetGrantedAt().CheckValid() != nil ||
		len(
			wire.GetVerifiedCandidateReceipt(),
		) == 0 || len(wire.GetVerifiedCandidateReceipt()) > maximumMySQLFenceReceiptBytes ||
		wire.GetDormant() == nil || wire.GetLaunch().GetMysql() == nil || wire.GetLoader() == nil ||
		wire.GetShutdown() == nil || wire.GetStopped() == nil || wire.GetTransfer() == nil || wire.GetAdopted() == nil {
		return invalidBackingChangeDelivery()
	}
	consumers := wire.GetReviewedConsumers()
	if len(consumers) == 0 && len(wire.GetCertificateSha256()) != 0 ||
		len(
			consumers,
		) > maximumMySQLPrivateAccessConsumers || len(consumers) != 0 && !nonzeroMySQLDigest(wire.GetCertificateSha256()) {
		return invalidBackingChangeDelivery()
	}
	var previous string
	for _, consumer := range consumers {
		if consumer.GetAttachId() <= previous || ids.Validate(ids.KindAttach, consumer.GetAttachId()) != nil ||
			ids.Validate(
				ids.KindTenant,
				consumer.GetTenantId(),
			) != nil || ids.Validate(ids.KindProject, consumer.GetProjectId()) != nil ||
			ids.Validate(
				ids.KindEnvironment,
				consumer.GetEnvironmentId(),
			) != nil || ids.Validate(ids.KindService, consumer.GetServiceId()) != nil {
			return invalidBackingChangeDelivery()
		}
		previous = consumer.GetAttachId()
	}
	_, err := MySQLFenceCandidateRoute(wire.GetScope())
	return err
}
