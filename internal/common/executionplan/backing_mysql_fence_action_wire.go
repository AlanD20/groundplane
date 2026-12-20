package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumMySQLFenceTargetBytes = 4096

type MySQLFenceActionExchange struct {
	Action    backingchange.MySQLFenceAction
	Storage   backingchange.MySQLFenceStorage
	Admission *backingchange.MySQLFenceActionRequest
}

type MySQLFenceActionAcknowledgement struct {
	Recorded *backingchange.MySQLFenceActionRequest
	Revision int64
	First    bool
}

func EncodeMySQLFenceActionRequest(
	scope *agentpb.BackingChangeMySQLFenceCandidateRequest,
	action backingchange.MySQLFenceAction,
	storage backingchange.MySQLFenceStorage,
	record *backingchange.MySQLFenceActionRequest,
) (*agentpb.BackingChangeMySQLFenceActionRequest, error) {
	request := &agentpb.BackingChangeMySQLFenceActionRequest{Scope: proto.CloneOf(scope),
		Action: encodeMySQLFenceAction(action), Storage: encodeMySQLFenceStorage(storage)}
	if record == nil {
		request.Mode = &agentpb.BackingChangeMySQLFenceActionRequest_Lookup{Lookup: true}
	} else {
		if record.GrantRevision != scope.GetGrantRevision() || record.Action != action || record.Storage != storage {
			return nil, invalidBackingChangeDelivery()
		}
		wire, err := encodeMySQLFenceAdmission(*record)
		if err != nil {
			return nil, err
		}
		request.Mode = &agentpb.BackingChangeMySQLFenceActionRequest_Admit{Admit: wire}
	}
	if _, err := DecodeMySQLFenceActionRequest(request); err != nil {
		return nil, err
	}
	return request, nil
}

func DecodeMySQLFenceActionRequest(
	wire *agentpb.BackingChangeMySQLFenceActionRequest,
) (MySQLFenceActionExchange, error) {
	var zero MySQLFenceActionExchange
	if wire == nil || RejectUnknown(wire) != nil || wire.GetLookup() == (wire.GetAdmit() != nil) {
		return zero, invalidBackingChangeDelivery()
	}
	if _, err := MySQLFenceCandidateRoute(wire.GetScope()); err != nil {
		return zero, err
	}
	action, storage := decodeMySQLFenceAction(wire.GetAction()), decodeMySQLFenceStorage(wire.GetStorage())
	if action == "" || !storage.Valid() {
		return zero, invalidBackingChangeDelivery()
	}
	decoded := MySQLFenceActionExchange{Action: action, Storage: storage}
	if wire.GetAdmit() != nil {
		admission, err := decodeMySQLFenceAdmission(wire, wire.GetAdmit())
		if err != nil {
			return zero, err
		}
		decoded.Admission = &admission
	}
	return decoded, nil
}

func EncodeMySQLFenceActionAck(
	request *agentpb.BackingChangeMySQLFenceActionRequest,
	result MySQLFenceActionAcknowledgement,
) (
	*agentpb.BackingChangeMySQLFenceActionAck, error,
) {
	ack := &agentpb.BackingChangeMySQLFenceActionAck{
		Request:        proto.CloneOf(request),
		ActionRevision: result.Revision,
		FirstAdmission: result.First,
	}
	if result.Recorded != nil {
		if result.Recorded.GrantRevision != request.GetScope().GetGrantRevision() ||
			result.Recorded.Action != decodeMySQLFenceAction(request.GetAction()) ||
			result.Recorded.Storage != decodeMySQLFenceStorage(request.GetStorage()) {
			return nil, invalidBackingChangeDelivery()
		}
		recorded, err := encodeMySQLFenceAdmission(*result.Recorded)
		if err != nil {
			return nil, err
		}
		ack.Recorded = recorded
	}
	if _, err := DecodeMySQLFenceActionAck(ack, request); err != nil {
		return nil, err
	}
	return ack, nil
}

func DecodeMySQLFenceActionAck(
	wire *agentpb.BackingChangeMySQLFenceActionAck,
	expected *agentpb.BackingChangeMySQLFenceActionRequest,
) (
	MySQLFenceActionAcknowledgement, error,
) {
	var zero MySQLFenceActionAcknowledgement
	request := wire.GetRequest()
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(request, expected) {
		return zero, invalidBackingChangeDelivery()
	}
	decoded, err := DecodeMySQLFenceActionRequest(request)
	if err != nil {
		return zero, err
	}
	if wire.GetRecorded() == nil {
		if decoded.Admission != nil || wire.GetActionRevision() != 0 || wire.GetFirstAdmission() {
			return zero, invalidBackingChangeDelivery()
		}
		return zero, nil
	}
	if wire.GetActionRevision() <= request.GetScope().GetGrantRevision() ||
		decoded.Admission == nil && wire.GetFirstAdmission() {
		return zero, invalidBackingChangeDelivery()
	}
	record, err := decodeMySQLFenceAdmission(request, wire.GetRecorded())
	if err != nil || decoded.Admission != nil && record != *decoded.Admission {
		return zero, invalidBackingChangeDelivery()
	}
	return MySQLFenceActionAcknowledgement{
		Recorded: &record,
		Revision: wire.GetActionRevision(),
		First:    wire.GetFirstAdmission(),
	}, nil
}

func MySQLFenceActionRoute(request *agentpb.BackingChangeMySQLFenceActionRequest) (string, error) {
	if _, err := DecodeMySQLFenceActionRequest(request); err != nil {
		return "", err
	}
	digest, err := mySQLFenceMessageDigest(request)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), nil
}

func mySQLFenceMessageDigest(message proto.Message) ([sha256.Size]byte, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
	if err != nil {
		return [sha256.Size]byte{}, invalidBackingChangeDelivery()
	}
	return sha256.Sum256(raw), nil
}

func encodeMySQLFenceAdmission(
	value backingchange.MySQLFenceActionRequest,
) (*agentpb.BackingChangeMySQLFenceAdmission, error) {
	value.Target.StartedAt = value.Target.StartedAt.UTC()
	if !value.Valid() {
		return nil, invalidBackingChangeDelivery()
	}
	target, err := json.Marshal(value.Target)
	if err != nil || len(target) > maximumMySQLFenceTargetBytes {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangeMySQLFenceAdmission{Target: target, RestartDisabled: value.RestartDisabled,
		EngineLogPrefix: encodeMySQLFenceLogPrefix(value.EngineLogPrefix)}, nil
}

func decodeMySQLFenceAdmission(request *agentpb.BackingChangeMySQLFenceActionRequest,
	wire *agentpb.BackingChangeMySQLFenceAdmission,
) (backingchange.MySQLFenceActionRequest, error) {
	var zero backingchange.MySQLFenceActionRequest
	var target backingchange.FenceTarget
	if raw := wire.GetTarget(); len(raw) == 0 || len(raw) > maximumMySQLFenceTargetBytes ||
		json.Unmarshal(raw, &target) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	target.StartedAt = target.StartedAt.UTC()
	canonical, err := json.Marshal(target)
	if err != nil || !bytes.Equal(canonical, wire.GetTarget()) {
		return zero, invalidBackingChangeDelivery()
	}
	prefix, err := decodeMySQLFenceLogPrefix(wire.GetEngineLogPrefix())
	if err != nil {
		return zero, err
	}
	record := backingchange.MySQLFenceActionRequest{GrantRevision: request.GetScope().GetGrantRevision(),
		Action: decodeMySQLFenceAction(request.GetAction()), Target: target, RestartDisabled: wire.GetRestartDisabled(),
		Storage: decodeMySQLFenceStorage(request.GetStorage()), EngineLogPrefix: prefix}
	if !record.Valid() {
		return zero, invalidBackingChangeDelivery()
	}
	return record, nil
}

func encodeMySQLFenceAction(action backingchange.MySQLFenceAction) agentpb.BackingChangeMySQLFenceAction {
	switch action {
	case backingchange.MySQLFenceDisableRestart:
		return agentpb.BackingChangeMySQLFenceAction_BACKING_CHANGE_MYSQL_FENCE_ACTION_DISABLE_RESTART
	case backingchange.MySQLFenceRequestShutdown:
		return agentpb.BackingChangeMySQLFenceAction_BACKING_CHANGE_MYSQL_FENCE_ACTION_REQUEST_SHUTDOWN
	default:
		return agentpb.BackingChangeMySQLFenceAction_BACKING_CHANGE_MYSQL_FENCE_ACTION_UNSPECIFIED
	}
}

func decodeMySQLFenceAction(action agentpb.BackingChangeMySQLFenceAction) backingchange.MySQLFenceAction {
	switch action {
	case agentpb.BackingChangeMySQLFenceAction_BACKING_CHANGE_MYSQL_FENCE_ACTION_DISABLE_RESTART:
		return backingchange.MySQLFenceDisableRestart
	case agentpb.BackingChangeMySQLFenceAction_BACKING_CHANGE_MYSQL_FENCE_ACTION_REQUEST_SHUTDOWN:
		return backingchange.MySQLFenceRequestShutdown
	default:
		return ""
	}
}

func encodeMySQLFenceStorage(storage backingchange.MySQLFenceStorage) *agentpb.BackingChangeMySQLFenceStorage {
	return &agentpb.BackingChangeMySQLFenceStorage{
		Device:     storage.Device,
		Inode:      storage.Inode,
		ServerUuid: storage.ServerUUID,
	}
}

func decodeMySQLFenceStorage(wire *agentpb.BackingChangeMySQLFenceStorage) backingchange.MySQLFenceStorage {
	return backingchange.MySQLFenceStorage{
		Device:     wire.GetDevice(),
		Inode:      wire.GetInode(),
		ServerUUID: wire.GetServerUuid(),
	}
}

func encodeMySQLFenceLogPrefix(prefix backingchange.MySQLFenceLogPrefix) *agentpb.BackingChangeMySQLFenceLogPrefix {
	if prefix == (backingchange.MySQLFenceLogPrefix{}) {
		return nil
	}
	return &agentpb.BackingChangeMySQLFenceLogPrefix{Size: prefix.Size, Sha256: prefix.SHA256[:]}
}

func decodeMySQLFenceLogPrefix(
	wire *agentpb.BackingChangeMySQLFenceLogPrefix,
) (backingchange.MySQLFenceLogPrefix, error) {
	if wire == nil {
		return backingchange.MySQLFenceLogPrefix{}, nil
	}
	if !nonzeroMySQLDigest(wire.GetSha256()) || wire.GetSize() == 0 ||
		wire.GetSize() > backingchange.MaximumMySQLFenceLogPrefix {
		return backingchange.MySQLFenceLogPrefix{}, invalidBackingChangeDelivery()
	}
	return backingchange.MySQLFenceLogPrefix{Size: wire.GetSize(), SHA256: [sha256.Size]byte(wire.GetSha256())}, nil
}
