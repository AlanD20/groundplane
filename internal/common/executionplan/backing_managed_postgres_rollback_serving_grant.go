package executionplan

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresRollbackServingAdmission struct {
	Effect           backingchange.RollbackEffect
	Revision         int64
	DispatchRevision int64
	Before           *ManagedPostgresRollbackServingReadback
	AdmittedAt       time.Time
	Replay           bool
	OriginalArtifact []byte
	Takeover         *ManagedPostgresRollbackPolicyTakeoverScope
}

type ManagedPostgresRollbackServingDispatch struct {
	SwitchRevision int64
	SwitchProof    workexecution.Input
	GrantRevision  int64
	Before         ManagedPostgresRollbackServingReadback
}

func EncodeManagedPostgresRollbackServingRequest(
	attempt workexecution.Attempt,
	switchRevision int64,
	switchProof workexecution.Input,
) (
	*agentpb.BackingChangeManagedPostgresRollbackServingRequest, error,
) {
	if !validManagedPostgresRollbackOriginalFenceScope(attempt, switchRevision, switchProof) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackServingRequest{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), SwitchRevision: switchRevision, SwitchProof: managedEndpointWireReference(switchProof)}, nil
}

func OpenManagedPostgresRollbackServingRequest(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingRequest,
	identity workexecution.Identity,
) (
	workexecution.Attempt, int64, workexecution.Input, error,
) {
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	attempt, err := openRunningManagedPostgresRollbackAttempt(
		wire.GetAttempt(),
		wire.GetAttemptStartedAtUnixNano(),
		identity,
	)
	if err != nil {
		return workexecution.Attempt{}, 0, workexecution.Input{}, err
	}
	proof := managedEndpointInput(wire.GetSwitchProof())
	if !validManagedPostgresRollbackOriginalFenceScope(attempt, wire.GetSwitchRevision(), proof) {
		return workexecution.Attempt{}, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, wire.GetSwitchRevision(), proof, nil
}

func EncodeManagedPostgresRollbackServingGrant(request *agentpb.BackingChangeManagedPostgresRollbackServingRequest,
	snapshot ManagedPostgresRollbackAssignment, admission ManagedPostgresRollbackServingAdmission,
) (*agentpb.BackingChangeManagedPostgresRollbackServingGrant, error) {
	if admission.Takeover != nil {
		return nil, invalidBackingChangeDelivery()
	}
	return encodeManagedPostgresRollbackServingGrant(request, snapshot, admission)
}

func encodeManagedPostgresRollbackServingGrant(request *agentpb.BackingChangeManagedPostgresRollbackServingRequest,
	snapshot ManagedPostgresRollbackAssignment, admission ManagedPostgresRollbackServingAdmission,
) (*agentpb.BackingChangeManagedPostgresRollbackServingGrant, error) {
	attempt, revision, proof, err := OpenManagedPostgresRollbackServingRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	if err != nil || !validManagedPostgresRollbackServingGrant(attempt, snapshot, revision, proof, admission) {
		return nil, invalidBackingChangeDelivery()
	}
	effect := admission.Effect
	wire := &agentpb.BackingChangeManagedPostgresRollbackServingGrant{Accepted: proto.CloneOf(request),
		Effect: &agentpb.BackingChangeManagedPostgresRollbackServingEffect{
			Plan:           managedEndpointWireReference(effect.Plan),
			TargetRuntime:  managedEndpointWireReference(effect.Target.Runtime),
			TargetVolumeId: effect.Target.VolumeID,
			After:          managedEndpointWireReference(effect.After),
			EndpointEpoch:  effect.EndpointEpoch,
		},
		GrantRevision: admission.Revision, DispatchRevision: admission.DispatchRevision, AdmittedAtUnixNano: admission.AdmittedAt.UnixNano(),
		Replay: admission.Replay, OriginalArtifact: bytes.Clone(admission.OriginalArtifact)}
	if admission.Before != nil {
		wire.Before = encodeManagedPostgresRollbackServingReadback(*admission.Before)
	}
	if admission.Takeover != nil {
		wire.Takeover = encodeManagedPostgresRollbackPolicyTakeoverScope(proto.CloneOf(request), *admission.Takeover)
	}
	return wire, nil
}

// OpenManagedPostgresRollbackServingGrant checks the exact reserved serving
// effect. A fresh reservation requires a separate restart-policy dispatch
// admission. Artifact bytes are borrowed until the caller clears the grant.
func OpenManagedPostgresRollbackServingGrant(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingGrant,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackServingRequest,
	snapshot ManagedPostgresRollbackAssignment,
) (ManagedPostgresRollbackServingAdmission, error) {
	if wire.GetTakeover() != nil {
		return ManagedPostgresRollbackServingAdmission{}, invalidBackingChangeDelivery()
	}
	return openManagedPostgresRollbackServingGrant(wire, expectedRequest, snapshot)
}

func openManagedPostgresRollbackServingGrant(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingGrant,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackServingRequest,
	snapshot ManagedPostgresRollbackAssignment,
) (ManagedPostgresRollbackServingAdmission, error) {
	var zero ManagedPostgresRollbackServingAdmission
	if wire == nil || len(wire.GetOriginalArtifact()) == 0 || len(wire.GetOriginalArtifact()) > MaximumPlanBytes ||
		RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedRequest) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, revision, proof, err := OpenManagedPostgresRollbackServingRequest(
		expectedRequest,
		rollbackEchoIdentity(expectedRequest.GetAttempt()),
	)
	if err != nil {
		return zero, err
	}
	body := wire.GetEffect()
	effect := backingchange.RollbackEffect{
		Plan:     managedEndpointInput(body.GetPlan()),
		Sequence: 5,
		Step:     backingchange.VerifyOriginalServing,
		Target: backingchange.RuntimeGeneration{
			Runtime:  managedEndpointInput(body.GetTargetRuntime()),
			VolumeID: body.GetTargetVolumeId(),
		},
		After:         managedEndpointInput(body.GetAfter()),
		EndpointEpoch: body.GetEndpointEpoch(),
	}
	admission := ManagedPostgresRollbackServingAdmission{
		Effect:           effect,
		Revision:         wire.GetGrantRevision(),
		DispatchRevision: wire.GetDispatchRevision(),
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
			UTC(),
		Replay:           wire.GetReplay(),
		OriginalArtifact: wire.GetOriginalArtifact(),
	}
	if before := wire.GetBefore(); before != nil {
		opened, err := openManagedPostgresRollbackServingReadback(before)
		if err != nil {
			return zero, err
		}
		admission.Before = &opened
	}
	if takeover := wire.GetTakeover(); takeover != nil {
		_, scope, _, _, err := openManagedPostgresRollbackPolicyTakeoverScope(
			takeover,
			managedRollbackPolicyTakeoverActor(takeover),
		)
		if err != nil || !proto.Equal(takeover.GetOriginal(), expectedRequest) {
			return zero, invalidBackingChangeDelivery()
		}
		admission.Takeover = &scope
	}
	if !validManagedPostgresRollbackServingGrant(attempt, snapshot, revision, proof, admission) {
		return zero, invalidBackingChangeDelivery()
	}
	return admission, nil
}

func ClearManagedPostgresRollbackServingGrant(wire *agentpb.BackingChangeManagedPostgresRollbackServingGrant) {
	if wire != nil {
		clear(wire.OriginalArtifact)
		wire.OriginalArtifact = nil
	}
}

func EncodeManagedPostgresRollbackServingDispatchRequest(
	request *agentpb.BackingChangeManagedPostgresRollbackServingRequest,
	grantRevision int64,
	before ManagedPostgresRollbackServingReadback,
) (*agentpb.BackingChangeManagedPostgresRollbackServingDispatchRequest, error) {
	if !validManagedPostgresRollbackServingReadbackShape(before) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackServingDispatchRequest{ServingRequest: proto.CloneOf(request),
		GrantRevision: grantRevision, Before: encodeManagedPostgresRollbackServingReadback(before)}
	if _, _, err := OpenManagedPostgresRollbackServingDispatchRequest(wire, rollbackEchoIdentity(request.GetAttempt())); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackServingDispatchRequest(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingDispatchRequest,
	identity workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackServingDispatch, error) {
	var zero ManagedPostgresRollbackServingDispatch
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, switched, proof, err := OpenManagedPostgresRollbackServingRequest(wire.GetServingRequest(), identity)
	if err != nil || !validPostgresRollbackAckRevision(switched, wire.GetGrantRevision()) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	before, err := openManagedPostgresRollbackServingReadback(wire.GetBefore())
	if err != nil || !validManagedPostgresRollbackServingAttemptReadback(attempt, before) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, ManagedPostgresRollbackServingDispatch{SwitchRevision: switched,
		SwitchProof: proof, GrantRevision: wire.GetGrantRevision(), Before: before}, nil
}

func EncodeManagedPostgresRollbackServingDispatchAck(
	request *agentpb.BackingChangeManagedPostgresRollbackServingDispatchRequest,
	revision int64,
	replay bool,
) (*agentpb.BackingChangeManagedPostgresRollbackServingDispatchAck, error) {
	wire := &agentpb.BackingChangeManagedPostgresRollbackServingDispatchAck{
		Accepted:         proto.CloneOf(request),
		DispatchRevision: revision,
		Replay:           replay,
	}
	if _, _, err := OpenManagedPostgresRollbackServingDispatchAck(wire, request); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackServingDispatchAck(wire *agentpb.BackingChangeManagedPostgresRollbackServingDispatchAck,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackServingDispatchRequest,
) (int64, bool, error) {
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedRequest) ||
		!validPostgresRollbackAckRevision(expectedRequest.GetGrantRevision(), wire.GetDispatchRevision()) {
		return 0, false, invalidBackingChangeDelivery()
	}
	if _, _, err := OpenManagedPostgresRollbackServingDispatchRequest(expectedRequest,
		rollbackEchoIdentity(expectedRequest.GetServingRequest().GetAttempt())); err != nil {
		return 0, false, err
	}
	return wire.GetDispatchRevision(), wire.GetReplay(), nil
}

// ManagedPostgresRollbackServingEffect reconstructs the committed reverse
// switch before deriving the final serving verification effect.
func ManagedPostgresRollbackServingEffect(
	snapshot ManagedPostgresRollbackAssignment,
) (backingchange.RollbackEffect, error) {
	var zero backingchange.RollbackEffect
	switched := snapshot.Switched
	if switched == nil || switched.GrantRevision <= snapshot.StartedRevision ||
		switched.DispatchRevision <= switched.GrantRevision ||
		snapshot.SwitchRevision <= switched.DispatchRevision ||
		switched.StartedRevision != snapshot.StartedRevision ||
		switched.StartedProof != snapshot.StartedProof ||
		snapshot.SwitchProof.ID != snapshot.Progress.Plan.ID ||
		snapshot.SwitchProof == snapshot.StartedProof ||
		snapshot.SwitchProof == snapshot.OriginalVerificationProof ||
		snapshot.SwitchProof == snapshot.FenceProof {
		return zero, invalidBackingChangeDelivery()
	}
	pending, err := managedPostgresRollbackSwitchProgress(snapshot)
	if err != nil {
		return zero, err
	}
	if !switched.Route.Converged(pending.Pending.EndpointEpoch) {
		return zero, invalidBackingChangeDelivery()
	}
	verified, err := pending.Acknowledge(snapshot.Plan, backingchange.RollbackReceipt{
		Effect: *pending.Pending, Observed: pending.Pending.Target, Proof: snapshot.SwitchProof,
		ObservedEndpointEpoch: switched.Route.ActiveGeneration,
	})
	if err != nil {
		return zero, err
	}
	next, err := verified.Begin(snapshot.Plan)
	if err != nil {
		return zero, err
	}
	return *next.Pending, nil
}

func validManagedPostgresRollbackServingGrant(attempt workexecution.Attempt, snapshot ManagedPostgresRollbackAssignment,
	switchRevision int64, switchProof workexecution.Input, admission ManagedPostgresRollbackServingAdmission,
) bool {
	if switchRevision != snapshot.SwitchRevision || switchProof != snapshot.SwitchProof ||
		(admission.DispatchRevision != 0) != (admission.Before != nil) ||
		len(
			admission.OriginalArtifact,
		) > MaximumPlanBytes || !matchesManagedPostgresOriginalArtifact(admission.OriginalArtifact, snapshot.Original) {
		return false
	}
	if admission.Takeover != nil {
		return admission.Before != nil &&
			ValidateManagedPostgresRollbackServingBefore(attempt, snapshot, admission, *admission.Before) == nil
	}
	if !validManagedPostgresRollbackServingAdmission(attempt, snapshot, admission) {
		return false
	}
	return admission.Before == nil ||
		admission.Replay && validPostgresRollbackAckRevision(admission.Revision, admission.DispatchRevision) &&
			ValidateManagedPostgresRollbackServingBefore(attempt, snapshot, admission, *admission.Before) == nil
}

func validManagedPostgresRollbackServingAdmission(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackServingAdmission,
) bool {
	if snapshot.Switched == nil || snapshot.Started == nil || snapshot.OriginalVerified == nil ||
		validateManagedPostgresRollbackOriginalObservation(attempt, snapshot, *snapshot.OriginalVerified) != nil ||
		validateManagedPostgresRollbackStartedReadback(attempt, snapshot, *snapshot.Started) != nil ||
		validateManagedPostgresRollbackSwitchReadback(attempt, snapshot, *snapshot.Switched) != nil {
		return false
	}
	effect, err := ManagedPostgresRollbackServingEffect(snapshot)
	return err == nil && admission.Effect == effect &&
		effect.EndpointEpoch == snapshot.Authority.Reverse.After.Generation &&
		validManagedPostgresRollbackFenceGrant(
			attempt,
			snapshot.SwitchRevision,
			admission.Revision,
			admission.AdmittedAt,
		) &&
		!admission.AdmittedAt.Before(snapshot.Switched.ObservedAt)
}
