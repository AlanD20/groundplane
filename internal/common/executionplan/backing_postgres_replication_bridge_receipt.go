package executionplan

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type PostgresReplicationBridgeAcknowledgment struct {
	Receipt         PostgresReplicationBridgeReceipt
	ReceiptRevision int64
	Evidence        workexecution.Input
	RecordedAt      time.Time
}

func EncodePostgresReplicationBridgeReceiptAck(request *agentpb.BackingChangePostgresReplicationBridgeRequest,
	ack PostgresReplicationBridgeAcknowledgment,
) (*agentpb.BackingChangePostgresReplicationBridgeReply, error) {
	reply, err := newPostgresReplicationBridgeReply(request)
	if err != nil {
		return nil, err
	}
	raw, err := encodePostgresBridgeWireReceipt(postgresBridgeNativeAction(request.GetAction()), ack.Receipt)
	if err != nil {
		return nil, err
	}
	reply.Result = &agentpb.BackingChangePostgresReplicationBridgeReply_Receipt{
		Receipt: &agentpb.BackingChangePostgresReplicationBridgeReceipt{
			ReceiptRevision: ack.ReceiptRevision, Evidence: managedEndpointWireReference(ack.Evidence), RecordedAt: timestamppb.New(ack.RecordedAt), Report: raw,
		},
	}
	if _, err := OpenPostgresReplicationBridgeReceiptAck(reply, request); err != nil {
		return nil, err
	}
	return reply, nil
}

func OpenPostgresReplicationBridgeReceiptAck(reply *agentpb.BackingChangePostgresReplicationBridgeReply,
	request *agentpb.BackingChangePostgresReplicationBridgeRequest,
) (PostgresReplicationBridgeAcknowledgment, error) {
	var zero PostgresReplicationBridgeAcknowledgment
	attempt, decoded, err := openPostgresReplicationBridgeReply(reply, request)
	if err != nil ||
		decoded.Mode != PostgresReplicationBridgeReport && decoded.Mode != PostgresReplicationBridgeReceiptLookup ||
		reply.GetReceipt() == nil {
		return zero, invalidBackingChangeDelivery()
	}
	ack := reply.GetReceipt()
	receipt, err := decodePostgresBridgeWireReceipt(decoded.Action, ack.GetReport())
	if err != nil || !validPostgresBridgeWireReceipt(decoded, receipt, attempt.AssignedAt, attempt.Deadline) ||
		decoded.Mode == PostgresReplicationBridgeReport && !bytes.Equal(request.GetReceiptReport(), ack.GetReport()) {
		return zero, invalidBackingChangeDelivery()
	}
	var lastAction int64
	var observedAt time.Time
	if receipt.Created != nil {
		lastAction, observedAt = receipt.Created.CreateRevision, receipt.Created.ObservedAt
	} else {
		lastAction, observedAt = receipt.Attached.AttachRevision, receipt.Attached.ObservedAt
	}
	at, evidence := ack.GetRecordedAt().AsTime(), managedEndpointInput(ack.GetEvidence())
	if ack.GetReceiptRevision() <= lastAction || evidence.ID != decoded.Scope.Bridge.ID ||
		!validPostgresBridgeWireInstant(at, observedAt, attempt.Deadline) {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationBridgeAcknowledgment{
		Receipt:         receipt,
		ReceiptRevision: ack.GetReceiptRevision(),
		Evidence:        evidence,
		RecordedAt:      at,
	}, nil
}

func validPostgresBridgeWireReceipt(
	request PostgresReplicationBridgeRequest,
	receipt PostgresReplicationBridgeReceipt,
	earliest, deadline time.Time,
) bool {
	var created *backingchange.PostgresReplicationCreatedPrivateBridge
	switch request.Action {
	case backingchange.PostgresReplicationBridgeCreate:
		if receipt.Created == nil || receipt.Attached != nil {
			return false
		}
		created = receipt.Created
	case backingchange.PostgresReplicationBridgeAttach:
		if receipt.Created != nil || receipt.Attached == nil ||
			receipt.Attached.AttachRevision <= receipt.Attached.Created.CreateRevision ||
			!backupCheckpointHexID(receipt.Attached.SourceEndpointID) ||
			!validPostgresBridgeWireInstant(
				receipt.Attached.ObservedAt,
				receipt.Attached.Created.ObservedAt,
				deadline,
			) {
			return false
		}
		created = &receipt.Attached.Created
	default:
		return false
	}
	return created.Scope == request.Scope.Bridge && created.CreateRevision > request.Scope.VerifyCandidateRevision &&
		backupCheckpointHexID(created.NetworkID) && backupCheckpointHexID(created.ServingNetworksSHA256) &&
		(created.ServingTopologySHA256 == "" || backupCheckpointHexID(created.ServingTopologySHA256)) &&
		validPostgresBridgeWireInstant(
			created.CreatedAt,
			earliest,
			deadline,
		) && validPostgresBridgeWireInstant(created.ObservedAt, created.CreatedAt, deadline)
}

func encodePostgresBridgeWireReceipt(
	action backingchange.PostgresReplicationBridgeAction,
	receipt PostgresReplicationBridgeReceipt,
) ([]byte, error) {
	if action == backingchange.PostgresReplicationBridgeCreate && receipt.Created != nil && receipt.Attached == nil {
		return json.Marshal(receipt.Created)
	}
	if action == backingchange.PostgresReplicationBridgeAttach && receipt.Attached != nil && receipt.Created == nil {
		return json.Marshal(receipt.Attached)
	}
	return nil, invalidBackingChangeDelivery()
}

func decodePostgresBridgeWireReceipt(
	action backingchange.PostgresReplicationBridgeAction,
	raw []byte,
) (PostgresReplicationBridgeReceipt, error) {
	if action == backingchange.PostgresReplicationBridgeCreate {
		var report backingchange.PostgresReplicationCreatedPrivateBridge
		if decodePostgresBridgeCanonical(raw, &report) == nil {
			return PostgresReplicationBridgeReceipt{Created: &report}, nil
		}
	}
	if action == backingchange.PostgresReplicationBridgeAttach {
		var report backingchange.PostgresReplicationAttachedPrivateBridge
		if decodePostgresBridgeCanonical(raw, &report) == nil {
			return PostgresReplicationBridgeReceipt{Attached: &report}, nil
		}
	}
	return PostgresReplicationBridgeReceipt{}, invalidBackingChangeDelivery()
}
