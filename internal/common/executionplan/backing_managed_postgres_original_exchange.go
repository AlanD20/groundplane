package executionplan

import (
	"bytes"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumManagedPostgresOriginalBodyBytes = 32 * 1024

const (
	ManagedPostgresOriginalRetireGrant   = agentpb.ManagedPostgresOriginalRecoveryAction_MANAGED_POSTGRES_ORIGINAL_RECOVERY_ACTION_RETIRE_GRANT
	ManagedPostgresOriginalRetired       = agentpb.ManagedPostgresOriginalRecoveryAction_MANAGED_POSTGRES_ORIGINAL_RECOVERY_ACTION_RETIRED
	ManagedPostgresOriginalStartGrant    = agentpb.ManagedPostgresOriginalRecoveryAction_MANAGED_POSTGRES_ORIGINAL_RECOVERY_ACTION_START_GRANT
	ManagedPostgresOriginalRunning       = agentpb.ManagedPostgresOriginalRecoveryAction_MANAGED_POSTGRES_ORIGINAL_RECOVERY_ACTION_RUNNING
	ManagedPostgresOriginalPolicyGrant   = agentpb.ManagedPostgresOriginalRecoveryAction_MANAGED_POSTGRES_ORIGINAL_RECOVERY_ACTION_POLICY_GRANT
	ManagedPostgresOriginalPolicyReceipt = agentpb.ManagedPostgresOriginalRecoveryAction_MANAGED_POSTGRES_ORIGINAL_RECOVERY_ACTION_POLICY_RECEIPT
	ManagedPostgresOriginalPublish       = agentpb.ManagedPostgresOriginalRecoveryAction_MANAGED_POSTGRES_ORIGINAL_RECOVERY_ACTION_PUBLISH
)

func EncodeManagedPostgresOriginalRequest(wireScope *agentpb.BackingChangeManagedPostgresOriginalScope,
	action agentpb.ManagedPostgresOriginalRecoveryAction, body any,
) (*agentpb.BackingChangeManagedPostgresOriginalRequest, error) {
	raw, err := EncodeManagedPostgresOriginalBody(body)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedPostgresOriginalRequest{
		Scope:  proto.CloneOf(wireScope),
		Action: action,
		Body:   raw,
	}
	if _, err := OpenManagedPostgresOriginalRequest(wire, managedPostgresOriginalReplacement(wireScope)); err != nil {
		return nil, err
	}
	return wire, nil
}

// OpenManagedPostgresOriginalRequest authenticates the closed envelope. The
// recipient must decode the concrete action body before touching authority.
func OpenManagedPostgresOriginalRequest(wire *agentpb.BackingChangeManagedPostgresOriginalRequest,
	replacement workexecution.Identity,
) (ManagedPostgresOriginalScope, error) {
	if wire == nil || RejectUnknown(wire) != nil || !validManagedPostgresOriginalBody(wire.GetBody()) {
		return ManagedPostgresOriginalScope{}, invalidBackingChangeDelivery()
	}
	switch wire.GetAction() {
	case ManagedPostgresOriginalRetireGrant, ManagedPostgresOriginalRetired,
		ManagedPostgresOriginalStartGrant, ManagedPostgresOriginalRunning,
		ManagedPostgresOriginalPolicyGrant, ManagedPostgresOriginalPolicyReceipt, ManagedPostgresOriginalPublish:
		return openManagedPostgresOriginalScope(wire.GetScope(), replacement)
	default:
		return ManagedPostgresOriginalScope{}, invalidBackingChangeDelivery()
	}
}

func EncodeManagedPostgresOriginalAck(
	request *agentpb.BackingChangeManagedPostgresOriginalRequest,
	revision int64,
	body any,
	next *agentpb.BackingChangeManagedPostgresOriginalDelivery,
) (*agentpb.BackingChangeManagedPostgresOriginalAck, error) {
	var raw []byte
	if body != nil {
		var err error
		raw, err = EncodeManagedPostgresOriginalBody(body)
		if err != nil {
			return nil, err
		}
	}
	wire := &agentpb.BackingChangeManagedPostgresOriginalAck{
		Accepted: proto.CloneOf(request),
		Revision: revision,
		Body:     raw,
		Next:     next,
	}
	if _, err := OpenManagedPostgresOriginalAck(wire, request, managedPostgresOriginalReplacement(request.GetScope())); err != nil {
		return nil, err
	}
	wire.Next = proto.CloneOf(next)
	return wire, nil
}

func OpenManagedPostgresOriginalAck(wire *agentpb.BackingChangeManagedPostgresOriginalAck,
	expectedRequest *agentpb.BackingChangeManagedPostgresOriginalRequest, replacement workexecution.Identity,
) (int64, error) {
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedRequest) {
		return 0, invalidBackingChangeDelivery()
	}
	scope, err := OpenManagedPostgresOriginalRequest(expectedRequest, replacement)
	if err != nil || wire.GetRevision() <= scope.PhaseRevision {
		return 0, invalidBackingChangeDelivery()
	}
	next := wire.GetNext()
	switch expectedRequest.GetAction() {
	case ManagedPostgresOriginalRetireGrant, ManagedPostgresOriginalStartGrant, ManagedPostgresOriginalPolicyGrant:
		if next != nil || !validManagedPostgresOriginalBody(wire.GetBody()) {
			return 0, invalidBackingChangeDelivery()
		}
	case ManagedPostgresOriginalPublish:
		if next != nil || len(wire.GetBody()) != 0 {
			return 0, invalidBackingChangeDelivery()
		}
	default:
		stage := managedPostgresOriginalNextStage(expectedRequest.GetAction())
		if stage != next.GetStage() || !proto.Equal(next.GetScope(), expectedRequest.GetScope()) ||
			len(wire.GetBody()) != 0 {
			return 0, invalidBackingChangeDelivery()
		}
		if _, err := OpenManagedPostgresOriginalDelivery(next, replacement); err != nil {
			return 0, err
		}
	}
	return wire.GetRevision(), nil
}

func managedPostgresOriginalNextStage(
	action agentpb.ManagedPostgresOriginalRecoveryAction,
) agentpb.ManagedPostgresOriginalRecoveryStage {
	switch action {
	case ManagedPostgresOriginalRetired:
		return ManagedPostgresOriginalRestartOriginal
	case ManagedPostgresOriginalRunning:
		return ManagedPostgresOriginalRestorePolicy
	case ManagedPostgresOriginalPolicyReceipt:
		return ManagedPostgresOriginalPublishStage
	default:
		return agentpb.ManagedPostgresOriginalRecoveryStage_MANAGED_POSTGRES_ORIGINAL_RECOVERY_STAGE_UNSPECIFIED
	}
}

// EncodeManagedPostgresOriginalBody seals a typed object for its selected action
// or resume stage. The recipient checks its own exact expected Go type.
func EncodeManagedPostgresOriginalBody(body any) ([]byte, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	if !validManagedPostgresOriginalBody(raw) {
		return nil, invalidBackingChangeDelivery()
	}
	return raw, nil
}

func DecodeManagedPostgresOriginalBody[T any](raw []byte) (T, error) {
	var value, zero T
	if !validManagedPostgresOriginalBody(raw) || json.Unmarshal(raw, &value) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, err := EncodeManagedPostgresOriginalBody(value)
	if err != nil || !bytes.Equal(raw, canonical) {
		return zero, invalidBackingChangeDelivery()
	}
	return value, nil
}

func validManagedPostgresOriginalBody(raw []byte) bool {
	if len(raw) < 2 || len(raw) > maximumManagedPostgresOriginalBodyBytes || raw[0] != '{' || raw[len(raw)-1] != '}' {
		return false
	}
	var compact bytes.Buffer
	return json.Compact(&compact, raw) == nil && bytes.Equal(raw, compact.Bytes())
}
