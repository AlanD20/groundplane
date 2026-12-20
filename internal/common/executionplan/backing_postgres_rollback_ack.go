package executionplan

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodePostgresRollbackFenceGrant(request *agentpb.BackingChangePostgresRollbackFencePreflight,
	effect backingchange.RollbackEffect, revision int64, replay bool,
) (*agentpb.BackingChangePostgresRollbackFenceGrant, error) {
	raw, err := canonicalPostgresRollbackFenceEffect(request, effect)
	if err != nil || revision <= 0 {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresRollbackFenceGrant{Accepted: proto.CloneOf(request), Effect: raw,
		GrantRevision: revision, Replay: replay}, nil
}

func OpenPostgresRollbackFenceGrant(grant *agentpb.BackingChangePostgresRollbackFenceGrant,
	request *agentpb.BackingChangePostgresRollbackFencePreflight, expected backingchange.RollbackEffect,
) (int64, bool, error) {
	raw, err := canonicalPostgresRollbackFenceEffect(request, expected)
	if err != nil || grant == nil || RejectUnknown(grant) != nil || grant.GetGrantRevision() <= 0 ||
		!proto.Equal(grant.GetAccepted(), request) || !bytes.Equal(raw, grant.GetEffect()) {
		return 0, false, invalidBackingChangeDelivery()
	}
	return grant.GetGrantRevision(), grant.GetReplay(), nil
}

func EncodePostgresRollbackFenceActionAck(request *agentpb.BackingChangePostgresRollbackFenceActionRequest,
	revision int64, replay bool,
) (*agentpb.BackingChangePostgresRollbackFenceActionAck, error) {
	if request == nil || RejectUnknown(request) != nil ||
		!validPostgresRollbackAckRevision(request.GetGrantRevision(), revision) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresRollbackFenceActionAck{
		Admitted:       proto.CloneOf(request),
		ActionRevision: revision,
		Replay:         replay,
	}, nil
}

func OpenPostgresRollbackFenceActionAck(ack *agentpb.BackingChangePostgresRollbackFenceActionAck,
	request *agentpb.BackingChangePostgresRollbackFenceActionRequest,
) (int64, bool, error) {
	if ack == nil || request == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetAdmitted(), request) ||
		!validPostgresRollbackAckRevision(request.GetGrantRevision(), ack.GetActionRevision()) {
		return 0, false, invalidBackingChangeDelivery()
	}
	return ack.GetActionRevision(), ack.GetReplay(), nil
}

func EncodePostgresRollbackFenceReceiptAck(request *agentpb.BackingChangePostgresRollbackFenceReport,
	revision int64, proof workexecution.Input, recordedAt time.Time,
) (*agentpb.BackingChangePostgresRollbackFenceReceiptAck, error) {
	if request == nil || RejectUnknown(request) != nil ||
		!validPostgresRollbackAckRevision(request.GetGrantRevision(), revision) ||
		!validPostgresRollbackProof(request.GetAttempt(), proof) ||
		!postgresRollbackWireInstant(recordedAt) ||
		recordedAt.UnixNano() < request.GetObservedAtUnixNano() {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresRollbackFenceReceiptAck{
		Accepted:           proto.CloneOf(request),
		ReceiptRevision:    revision,
		ProofId:            proof.ID,
		ProofSha256:        proof.SHA256,
		RecordedAtUnixNano: recordedAt.UnixNano(),
	}, nil
}

func OpenPostgresRollbackFenceReceiptAck(ack *agentpb.BackingChangePostgresRollbackFenceReceiptAck,
	request *agentpb.BackingChangePostgresRollbackFenceReport,
) (workexecution.Input, int64, time.Time, error) {
	proof := workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}
	if ack == nil || request == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetAccepted(), request) ||
		!validPostgresRollbackAckRevision(request.GetGrantRevision(), ack.GetReceiptRevision()) ||
		!validPostgresRollbackProof(request.GetAttempt(), proof) || ack.GetRecordedAtUnixNano() <= 0 ||
		ack.GetRecordedAtUnixNano() < request.GetObservedAtUnixNano() {
		return workexecution.Input{}, 0, time.Time{}, invalidBackingChangeDelivery()
	}
	return proof, ack.GetReceiptRevision(), time.Unix(0, ack.GetRecordedAtUnixNano()).UTC(), nil
}

func EncodePostgresRollbackOriginalAck(request *agentpb.BackingChangePostgresRollbackOriginalReport,
	revision int64, proof workexecution.Input,
) (*agentpb.BackingChangePostgresRollbackOriginalAck, error) {
	if request == nil || RejectUnknown(request) != nil ||
		!validPostgresRollbackAckRevision(request.GetFenceRevision(), revision) ||
		!validPostgresRollbackProof(request.GetAttempt(), proof) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresRollbackOriginalAck{
		Accepted:        proto.CloneOf(request),
		ReceiptRevision: revision,
		ProofId:         proof.ID,
		ProofSha256:     proof.SHA256,
	}, nil
}

func OpenPostgresRollbackOriginalAck(ack *agentpb.BackingChangePostgresRollbackOriginalAck,
	request *agentpb.BackingChangePostgresRollbackOriginalReport,
) (workexecution.Input, int64, error) {
	proof := workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}
	if ack == nil || request == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetAccepted(), request) ||
		!validPostgresRollbackAckRevision(request.GetFenceRevision(), ack.GetReceiptRevision()) ||
		!validPostgresRollbackProof(request.GetAttempt(), proof) {
		return workexecution.Input{}, 0, invalidBackingChangeDelivery()
	}
	return proof, ack.GetReceiptRevision(), nil
}

func canonicalPostgresRollbackFenceEffect(request *agentpb.BackingChangePostgresRollbackFencePreflight,
	effect backingchange.RollbackEffect,
) ([]byte, error) {
	if request == nil || RejectUnknown(request) != nil {
		return nil, invalidBackingChangeDelivery()
	}
	input := request.GetAttempt().GetInput()
	plan := workexecution.Input{ID: input.GetInputId(), SHA256: hex.EncodeToString(input.GetSha256())}
	serving, err := DecodeStartedBackingPostgresCandidate(request.GetServing())
	if err != nil {
		return nil, err
	}
	generation, err := serving.Prepared.Generation()
	if err != nil || plan.Validate() != nil ||
		effect != (backingchange.RollbackEffect{Plan: plan, Sequence: 1, Step: backingchange.FenceCurrent, Target: generation}) {
		return nil, invalidBackingChangeDelivery()
	}
	return json.Marshal(effect)
}

func validPostgresRollbackAckRevision(parent, revision int64) bool {
	return parent > 0 && revision > parent
}

func validPostgresRollbackProof(attempt *agentpb.WorkAttemptIdentity, proof workexecution.Input) bool {
	return proof.Validate() == nil && proof.ID == attempt.GetInput().GetInputId()
}
