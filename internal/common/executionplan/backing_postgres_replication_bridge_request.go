package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const PostgresReplicationBridgeExchangeKind = "backing_change_postgres_replication_bridge"
const maximumPostgresReplicationBridgePayload = 8192

type PostgresReplicationBridgeMode string

const (
	PostgresReplicationBridgePreflight     PostgresReplicationBridgeMode = "preflight"
	PostgresReplicationBridgeGrantLookup   PostgresReplicationBridgeMode = "grant_lookup"
	PostgresReplicationBridgeReport        PostgresReplicationBridgeMode = "receipt_report"
	PostgresReplicationBridgeReceiptLookup PostgresReplicationBridgeMode = "receipt_lookup"
)

type PostgresReplicationBridgeScope struct {
	VerifyCandidateRevision int64
	Bridge                  workexecution.Input
	Source                  backingchange.RuntimeGeneration
}

type PostgresReplicationBridgeRequest struct {
	Scope     PostgresReplicationBridgeScope
	Action    backingchange.PostgresReplicationBridgeAction
	Mode      PostgresReplicationBridgeMode
	Preflight *backingchange.PostgresReplicationPrivateBridgePreflight
	Receipt   PostgresReplicationBridgeReceipt
}

type PostgresReplicationBridgeReceipt struct {
	Created  *backingchange.PostgresReplicationCreatedPrivateBridge
	Attached *backingchange.PostgresReplicationAttachedPrivateBridge
}

func EncodePostgresReplicationBridgeRequest(attempt workexecution.Attempt, request PostgresReplicationBridgeRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRequest, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	action := postgresBridgeWireAction(request.Action)
	scope := request.Scope
	if attempt.StartedAt == nil || attempt.FinishedAt != nil || action == 0 ||
		!validPostgresBridgeWireRequest(request, attempt, *attempt.StartedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRequest{
		Attempt:                 identity,
		VerifyCandidateRevision: scope.VerifyCandidateRevision,
		BridgeScope: managedEndpointWireReference(
			scope.Bridge,
		),
		SourceRuntime:  managedEndpointWireReference(scope.Source.Runtime),
		SourceVolumeId: scope.Source.VolumeID,
		Action:         action,
	}
	switch request.Mode {
	case PostgresReplicationBridgePreflight:
		body, err := json.Marshal(request.Preflight)
		if err != nil {
			return nil, err
		}
		wire.Mode = &agentpb.BackingChangePostgresReplicationBridgeRequest_Preflight{Preflight: body}
	case PostgresReplicationBridgeGrantLookup:
		wire.Mode = &agentpb.BackingChangePostgresReplicationBridgeRequest_GrantLookup{GrantLookup: true}
	case PostgresReplicationBridgeReport:
		body, err := encodePostgresBridgeWireReceipt(request.Action, request.Receipt)
		if err != nil {
			return nil, err
		}
		wire.Mode = &agentpb.BackingChangePostgresReplicationBridgeRequest_ReceiptReport{ReceiptReport: body}
	case PostgresReplicationBridgeReceiptLookup:
		wire.Mode = &agentpb.BackingChangePostgresReplicationBridgeRequest_ReceiptLookup{ReceiptLookup: true}
	}
	return wire, nil
}

func DecodePostgresReplicationBridgeRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, PostgresReplicationBridgeRequest, error) {
	var zero PostgresReplicationBridgeRequest
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), authenticated)
	if err != nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	action := postgresBridgeNativeAction(wire.GetAction())
	request := PostgresReplicationBridgeRequest{
		Action: action,
		Scope: PostgresReplicationBridgeScope{VerifyCandidateRevision: wire.GetVerifyCandidateRevision(),
			Bridge: managedEndpointInput(wire.GetBridgeScope()), Source: backingchange.RuntimeGeneration{
				Runtime: managedEndpointInput(wire.GetSourceRuntime()), VolumeID: wire.GetSourceVolumeId(),
			}},
	}
	switch mode := wire.GetMode().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRequest_Preflight:
		var observed backingchange.PostgresReplicationPrivateBridgePreflight
		if mode == nil || decodePostgresBridgeCanonical(mode.Preflight, &observed) != nil {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		request.Mode, request.Preflight = PostgresReplicationBridgePreflight, &observed
	case *agentpb.BackingChangePostgresReplicationBridgeRequest_GrantLookup:
		if mode != nil && mode.GrantLookup {
			request.Mode = PostgresReplicationBridgeGrantLookup
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRequest_ReceiptReport:
		if mode == nil {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		request.Mode = PostgresReplicationBridgeReport
		request.Receipt, err = decodePostgresBridgeWireReceipt(action, mode.ReceiptReport)
		if err != nil {
			return workexecution.Attempt{}, zero, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRequest_ReceiptLookup:
		if mode != nil && mode.ReceiptLookup {
			request.Mode = PostgresReplicationBridgeReceiptLookup
		}
	}
	if !validPostgresBridgeWireRequest(request, attempt, attempt.AssignedAt) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, request, nil
}

func PostgresReplicationBridgeRequestRoute(
	request *agentpb.BackingChangePostgresReplicationBridgeRequest,
) (string, error) {
	if _, _, err := DecodePostgresReplicationBridgeRequest(request, rollbackEchoIdentity(request.GetAttempt())); err != nil {
		return "", err
	}
	digest, err := postgresBridgeRequestDigest(request)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), nil
}

func validPostgresBridgeWireRequest(
	request PostgresReplicationBridgeRequest,
	attempt workexecution.Attempt,
	earliest time.Time,
) bool {
	scope := request.Scope
	if attempt.Direction != workexecution.Forward || postgresBridgeWireAction(request.Action) == 0 ||
		scope.VerifyCandidateRevision <= 0 ||
		!validManagedEndpointReference(attempt, scope.Bridge) ||
		scope.Source.Runtime.Validate() != nil ||
		ids.Validate(ids.KindVolume, scope.Source.VolumeID) != nil {
		return false
	}
	emptyReceipt := request.Receipt == (PostgresReplicationBridgeReceipt{})
	switch request.Mode {
	case PostgresReplicationBridgePreflight:
		return emptyReceipt && request.Preflight != nil &&
			validPostgresBridgeWirePreflight(request, *request.Preflight, earliest, attempt.Deadline)
	case PostgresReplicationBridgeGrantLookup, PostgresReplicationBridgeReceiptLookup:
		return emptyReceipt && request.Preflight == nil
	case PostgresReplicationBridgeReport:
		return request.Preflight == nil &&
			validPostgresBridgeWireReceipt(request, request.Receipt, earliest, attempt.Deadline)
	default:
		return false
	}
}

func validPostgresBridgeWirePreflight(
	request PostgresReplicationBridgeRequest,
	observed backingchange.PostgresReplicationPrivateBridgePreflight,
	earliest, deadline time.Time,
) bool {
	return observed.Validate() == nil && observed.Action == request.Action && observed.Scope == request.Scope.Bridge &&
		observed.Source == request.Scope.Source && validPostgresBridgeWireInstant(observed.ObservedAt, earliest, deadline) &&
		(request.Action == backingchange.PostgresReplicationBridgeCreate || observed.CreateRevision > request.Scope.VerifyCandidateRevision)
}

func postgresBridgeWireAction(
	action backingchange.PostgresReplicationBridgeAction,
) agentpb.BackingChangePostgresReplicationBridgeAction {
	switch action {
	case backingchange.PostgresReplicationBridgeCreate:
		return agentpb.BackingChangePostgresReplicationBridgeAction_BACKING_CHANGE_POSTGRES_REPLICATION_BRIDGE_ACTION_CREATE
	case backingchange.PostgresReplicationBridgeAttach:
		return agentpb.BackingChangePostgresReplicationBridgeAction_BACKING_CHANGE_POSTGRES_REPLICATION_BRIDGE_ACTION_ATTACH_SOURCE
	default:
		return 0
	}
}

func postgresBridgeNativeAction(
	action agentpb.BackingChangePostgresReplicationBridgeAction,
) backingchange.PostgresReplicationBridgeAction {
	switch action {
	case agentpb.BackingChangePostgresReplicationBridgeAction_BACKING_CHANGE_POSTGRES_REPLICATION_BRIDGE_ACTION_CREATE:
		return backingchange.PostgresReplicationBridgeCreate
	case agentpb.BackingChangePostgresReplicationBridgeAction_BACKING_CHANGE_POSTGRES_REPLICATION_BRIDGE_ACTION_ATTACH_SOURCE:
		return backingchange.PostgresReplicationBridgeAttach
	default:
		return ""
	}
}

func validPostgresBridgeWireInstant(at, earliest, deadline time.Time) bool {
	return postgresRollbackWireInstant(at) && at.Location() == time.UTC && !at.Before(earliest) && at.Before(deadline)
}

func decodePostgresBridgeCanonical[T any](raw []byte, output *T) error {
	return decodeBoundedPostgresCanonical(raw, output, maximumPostgresReplicationBridgePayload)
}

func decodeBoundedPostgresCanonical[T any](raw []byte, output *T, maximum int) error {
	if len(raw) == 0 || len(raw) > maximum || json.Unmarshal(raw, output) != nil {
		return invalidBackingChangeDelivery()
	}
	canonical, err := json.Marshal(output)
	if err != nil || !bytes.Equal(raw, canonical) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func postgresBridgeRequestDigest(
	request *agentpb.BackingChangePostgresReplicationBridgeRequest,
) ([sha256.Size]byte, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(raw), nil
}
