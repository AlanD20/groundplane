package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresRollbackFenceAdmission struct {
	Effect     backingchange.RollbackEffect
	Revision   int64
	AdmittedAt time.Time
	Replay     bool
}

type ManagedPostgresRollbackFenceAction struct {
	GrantRevision int64
	Effect        backingchange.RollbackEffect
	Action        agentpb.BackingChangePostgresFenceAction
}

func EncodeManagedPostgresRollbackFenceGrantRequest(attempt workexecution.Attempt, preflightRevision int64) (
	*agentpb.BackingChangeManagedPostgresRollbackFenceGrantRequest, error,
) {
	if !validRunningManagedPostgresRollbackAttempt(attempt) || preflightRevision <= 0 {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackFenceGrantRequest{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), PreflightRevision: preflightRevision}, nil
}

func OpenManagedPostgresRollbackFenceGrantRequest(wire *agentpb.BackingChangeManagedPostgresRollbackFenceGrantRequest,
	identity workexecution.Identity,
) (workexecution.Attempt, int64, error) {
	if wire == nil || RejectUnknown(wire) != nil || wire.GetPreflightRevision() <= 0 {
		return workexecution.Attempt{}, 0, invalidBackingChangeDelivery()
	}
	attempt, err := openRunningManagedPostgresRollbackAttempt(
		wire.GetAttempt(),
		wire.GetAttemptStartedAtUnixNano(),
		identity,
	)
	if err != nil {
		return workexecution.Attempt{}, 0, err
	}
	return attempt, wire.GetPreflightRevision(), nil
}

func EncodeManagedPostgresRollbackFenceGrant(request *agentpb.BackingChangeManagedPostgresRollbackFenceGrantRequest,
	effect backingchange.RollbackEffect, revision int64, admittedAt time.Time, replay bool,
) (*agentpb.BackingChangeManagedPostgresRollbackFenceGrant, error) {
	attempt, preflight, err := OpenManagedPostgresRollbackFenceGrantRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	if err != nil || !validManagedPostgresRollbackFenceEffect(attempt, effect) ||
		!validManagedPostgresRollbackFenceGrant(attempt, preflight, revision, admittedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangeManagedPostgresRollbackFenceGrant{
		Accepted:           proto.CloneOf(request),
		Effect:             encodeManagedPostgresRollbackFenceEffect(effect),
		GrantRevision:      revision,
		AdmittedAtUnixNano: admittedAt.UnixNano(),
		Replay:             replay,
	}, nil
}

func OpenManagedPostgresRollbackFenceGrant(
	wire *agentpb.BackingChangeManagedPostgresRollbackFenceGrant,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackFenceGrantRequest,
	expectedEffect backingchange.RollbackEffect,
) (ManagedPostgresRollbackFenceAdmission, error) {
	var zero ManagedPostgresRollbackFenceAdmission
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedRequest) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, preflight, err := OpenManagedPostgresRollbackFenceGrantRequest(
		expectedRequest,
		rollbackEchoIdentity(expectedRequest.GetAttempt()),
	)
	if err != nil {
		return zero, err
	}
	effect, err := openManagedPostgresRollbackFenceEffect(wire.GetEffect(), attempt)
	admittedAt := time.Unix(0, wire.GetAdmittedAtUnixNano()).UTC()
	if err != nil || effect != expectedEffect ||
		!validManagedPostgresRollbackFenceGrant(attempt, preflight, wire.GetGrantRevision(), admittedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	return ManagedPostgresRollbackFenceAdmission{Effect: effect, Revision: wire.GetGrantRevision(),
		AdmittedAt: admittedAt, Replay: wire.GetReplay()}, nil
}

func EncodeManagedPostgresRollbackFenceAction(
	attempt workexecution.Attempt,
	action ManagedPostgresRollbackFenceAction,
) (
	*agentpb.BackingChangeManagedPostgresRollbackFenceActionRequest, error,
) {
	if !validRunningManagedPostgresRollbackAttempt(attempt) ||
		!validManagedPostgresRollbackFenceAction(attempt, action) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackFenceActionRequest{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), GrantRevision: action.GrantRevision,
		Effect: encodeManagedPostgresRollbackFenceEffect(action.Effect), Action: action.Action}, nil
}

func OpenManagedPostgresRollbackFenceAction(wire *agentpb.BackingChangeManagedPostgresRollbackFenceActionRequest,
	identity workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackFenceAction, error) {
	var zero ManagedPostgresRollbackFenceAction
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, err := openRunningManagedPostgresRollbackAttempt(
		wire.GetAttempt(),
		wire.GetAttemptStartedAtUnixNano(),
		identity,
	)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	effect, err := openManagedPostgresRollbackFenceEffect(wire.GetEffect(), attempt)
	action := ManagedPostgresRollbackFenceAction{
		GrantRevision: wire.GetGrantRevision(),
		Effect:        effect,
		Action:        wire.GetAction(),
	}
	if err != nil || !validManagedPostgresRollbackFenceAction(attempt, action) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, action, nil
}

func EncodeManagedPostgresRollbackFenceActionAck(
	request *agentpb.BackingChangeManagedPostgresRollbackFenceActionRequest,
	revision int64,
	replay bool,
) (*agentpb.BackingChangeManagedPostgresRollbackFenceActionAck, error) {
	if _, _, err := OpenManagedPostgresRollbackFenceAction(request, rollbackEchoIdentity(request.GetAttempt())); err != nil ||
		!validPostgresRollbackAckRevision(request.GetGrantRevision(), revision) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangeManagedPostgresRollbackFenceActionAck{
		Admitted:       proto.CloneOf(request),
		ActionRevision: revision,
		Replay:         replay,
	}, nil
}

func OpenManagedPostgresRollbackFenceActionAck(wire *agentpb.BackingChangeManagedPostgresRollbackFenceActionAck,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackFenceActionRequest,
) (int64, bool, error) {
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAdmitted(), expectedRequest) ||
		!validPostgresRollbackAckRevision(expectedRequest.GetGrantRevision(), wire.GetActionRevision()) {
		return 0, false, invalidBackingChangeDelivery()
	}
	if _, _, err := OpenManagedPostgresRollbackFenceAction(expectedRequest, rollbackEchoIdentity(expectedRequest.GetAttempt())); err != nil {
		return 0, false, err
	}
	return wire.GetActionRevision(), wire.GetReplay(), nil
}

func validManagedPostgresRollbackFenceGrant(
	attempt workexecution.Attempt,
	preflight, revision int64,
	admittedAt time.Time,
) bool {
	return validPostgresRollbackAckRevision(preflight, revision) &&
		canonicalManagedPostgresRollbackInstant(admittedAt) &&
		!admittedAt.Before(*attempt.StartedAt) &&
		admittedAt.Before(attempt.Deadline)
}

func openRunningManagedPostgresRollbackAttempt(
	wire *agentpb.WorkAttemptIdentity,
	startedAt int64,
	identity workexecution.Identity,
) (workexecution.Attempt, error) {
	attempt, err := workexecution.DecodeAgentAttempt(wire, identity)
	if err != nil {
		return workexecution.Attempt{}, err
	}
	started := time.Unix(0, startedAt).UTC()
	attempt.StartedAt = &started
	if !validRunningManagedPostgresRollbackAttempt(attempt) {
		return workexecution.Attempt{}, invalidBackingChangeDelivery()
	}
	return attempt, nil
}

func validRunningManagedPostgresRollbackAttempt(attempt workexecution.Attempt) bool {
	return attempt.Validate() == nil && attempt.Executor.Executor == workexecution.Agent &&
		attempt.Direction == workexecution.Forward &&
		attempt.StartedAt != nil &&
		attempt.FinishedAt == nil &&
		canonicalManagedPostgresRollbackInstant(*attempt.StartedAt)
}

func validManagedPostgresRollbackFenceAction(
	attempt workexecution.Attempt,
	action ManagedPostgresRollbackFenceAction,
) bool {
	return action.GrantRevision > 0 && validManagedPostgresRollbackFenceEffect(attempt, action.Effect) &&
		(action.Action == agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_DISABLE_RESTART ||
			action.Action == agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_REQUEST_SHUTDOWN)
}

func validManagedPostgresRollbackFenceEffect(attempt workexecution.Attempt, effect backingchange.RollbackEffect) bool {
	return validManagedEndpointReference(attempt, effect.Plan) && effect.Target.Runtime.Validate() == nil &&
		ids.Validate(ids.KindVolume, effect.Target.VolumeID) == nil &&
		effect == (backingchange.RollbackEffect{Plan: effect.Plan, Target: effect.Target, Step: backingchange.FenceCurrent, Sequence: 1})
}

func encodeManagedPostgresRollbackFenceEffect(
	effect backingchange.RollbackEffect,
) *agentpb.BackingChangeManagedPostgresRollbackFenceEffect {
	return &agentpb.BackingChangeManagedPostgresRollbackFenceEffect{Plan: managedEndpointWireReference(effect.Plan),
		TargetRuntime: managedEndpointWireReference(effect.Target.Runtime), TargetVolumeId: effect.Target.VolumeID}
}

func openManagedPostgresRollbackFenceEffect(wire *agentpb.BackingChangeManagedPostgresRollbackFenceEffect,
	attempt workexecution.Attempt,
) (backingchange.RollbackEffect, error) {
	effect := backingchange.RollbackEffect{
		Plan:     managedEndpointInput(wire.GetPlan()),
		Sequence: 1,
		Step:     backingchange.FenceCurrent,
		Target: backingchange.RuntimeGeneration{
			Runtime:  managedEndpointInput(wire.GetTargetRuntime()),
			VolumeID: wire.GetTargetVolumeId(),
		},
	}
	if !validManagedPostgresRollbackFenceEffect(attempt, effect) {
		return backingchange.RollbackEffect{}, invalidBackingChangeDelivery()
	}
	return effect, nil
}
