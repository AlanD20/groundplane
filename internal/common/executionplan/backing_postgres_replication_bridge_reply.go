package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodePostgresReplicationBridgeGrant(request *agentpb.BackingChangePostgresReplicationBridgeRequest,
	grant backingchange.PostgresReplicationPrivateBridgeGrant,
) (*agentpb.BackingChangePostgresReplicationBridgeReply, error) {
	reply, err := newPostgresReplicationBridgeReply(request)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(grant)
	if err != nil {
		return nil, err
	}
	reply.Result = &agentpb.BackingChangePostgresReplicationBridgeReply_Grant{Grant: raw}
	if _, err := OpenPostgresReplicationBridgeGrant(reply, request); err != nil {
		return nil, err
	}
	return reply, nil
}

func OpenPostgresReplicationBridgeGrant(reply *agentpb.BackingChangePostgresReplicationBridgeReply,
	request *agentpb.BackingChangePostgresReplicationBridgeRequest,
) (backingchange.PostgresReplicationPrivateBridgeGrant, error) {
	var zero backingchange.PostgresReplicationPrivateBridgeGrant
	attempt, decoded, err := openPostgresReplicationBridgeReply(reply, request)
	if err != nil ||
		decoded.Mode != PostgresReplicationBridgePreflight && decoded.Mode != PostgresReplicationBridgeGrantLookup {
		return zero, invalidBackingChangeDelivery()
	}
	var grant backingchange.PostgresReplicationPrivateBridgeGrant
	if decodePostgresBridgeCanonical(reply.GetGrant(), &grant) != nil ||
		!validPostgresBridgeWirePreflight(decoded, grant.Preflight, attempt.AssignedAt, attempt.Deadline) ||
		grant.Revision <= max(decoded.Scope.VerifyCandidateRevision, grant.Preflight.CreateRevision) ||
		!validPostgresBridgeWireInstant(grant.AdmittedAt, grant.Preflight.ObservedAt, attempt.Deadline) ||
		grant.ExpiresAt.Location() != time.UTC || grant.ExpiresAt.After(attempt.Deadline) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > backingchange.PostgresReplicationPrivateBridgeGrantWindow ||
		decoded.Preflight != nil &&
			grant.Preflight != *decoded.Preflight || decoded.Mode == PostgresReplicationBridgeGrantLookup && !grant.Replay {
		return zero, invalidBackingChangeDelivery()
	}
	return grant, nil
}

// PostgresReplicationBridgeReplyRoute matches a reply to the exact pending
// exchange. Grant and receipt semantics are checked against the request on
// delivery, so no standalone routing result is execution authority.
func PostgresReplicationBridgeReplyRoute(reply *agentpb.BackingChangePostgresReplicationBridgeReply) (string, error) {
	var zeroDigest [sha256.Size]byte
	if reply.GetAttempt() == nil || RejectUnknown(reply) != nil ||
		postgresBridgeNativeAction(reply.GetAction()) == "" ||
		len(reply.GetRequestSha256()) != sha256.Size ||
		bytes.Equal(reply.GetRequestSha256(), zeroDigest[:]) {
		return "", invalidBackingChangeDelivery()
	}
	if _, err := workexecution.DecodeAgentAttempt(reply.GetAttempt(), rollbackEchoIdentity(reply.GetAttempt())); err != nil {
		return "", invalidBackingChangeDelivery()
	}
	switch payload := reply.GetResult().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeReply_Grant:
		if payload == nil || len(payload.Grant) == 0 || len(payload.Grant) > maximumPostgresReplicationBridgePayload {
			return "", invalidBackingChangeDelivery()
		}
	case *agentpb.BackingChangePostgresReplicationBridgeReply_Receipt:
		if payload == nil {
			return "", invalidBackingChangeDelivery()
		}
		receipt := payload.Receipt
		if receipt.GetReceiptRevision() <= 0 || managedEndpointInput(receipt.GetEvidence()).Validate() != nil ||
			receipt.GetRecordedAt().CheckValid() != nil || len(receipt.GetReport()) == 0 || len(receipt.GetReport()) > maximumPostgresReplicationBridgePayload {
			return "", invalidBackingChangeDelivery()
		}
	default:
		return "", invalidBackingChangeDelivery()
	}
	return hex.EncodeToString(reply.GetRequestSha256()), nil
}

func newPostgresReplicationBridgeReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeReply, error) {
	if _, _, err := DecodePostgresReplicationBridgeRequest(request, rollbackEchoIdentity(request.GetAttempt())); err != nil {
		return nil, err
	}
	digest, err := postgresBridgeRequestDigest(request)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresReplicationBridgeReply{Attempt: proto.CloneOf(request.GetAttempt()),
		RequestSha256: digest[:], Action: request.GetAction()}, nil
}

func openPostgresReplicationBridgeReply(reply *agentpb.BackingChangePostgresReplicationBridgeReply,
	request *agentpb.BackingChangePostgresReplicationBridgeRequest,
) (workexecution.Attempt, PostgresReplicationBridgeRequest, error) {
	if !proto.Equal(reply.GetAttempt(), request.GetAttempt()) || reply.GetAction() != request.GetAction() {
		return workexecution.Attempt{}, PostgresReplicationBridgeRequest{}, invalidBackingChangeDelivery()
	}
	if _, err := PostgresReplicationBridgeReplyRoute(reply); err != nil {
		return workexecution.Attempt{}, PostgresReplicationBridgeRequest{}, err
	}
	attempt, decoded, err := DecodePostgresReplicationBridgeRequest(request, rollbackEchoIdentity(request.GetAttempt()))
	if err != nil {
		return workexecution.Attempt{}, PostgresReplicationBridgeRequest{}, err
	}
	digest, err := postgresBridgeRequestDigest(request)
	if err != nil || !bytes.Equal(reply.GetRequestSha256(), digest[:]) {
		return workexecution.Attempt{}, PostgresReplicationBridgeRequest{}, invalidBackingChangeDelivery()
	}
	return attempt, decoded, nil
}
