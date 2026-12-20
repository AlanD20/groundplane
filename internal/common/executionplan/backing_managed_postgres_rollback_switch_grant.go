package executionplan

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresRollbackSwitchAdmission struct {
	Effect           backingchange.RollbackEffect
	Revision         int64
	DispatchRevision int64
	AdmittedAt       time.Time
	Replay           bool
	OriginalArtifact []byte
	Takeover         *ManagedPostgresRollbackSwitchTakeoverScope
}

type ManagedPostgresRollbackSwitchDispatch struct {
	StartedRevision int64
	StartedProof    workexecution.Input
	GrantRevision   int64
}

func EncodeManagedPostgresRollbackSwitchRequest(
	attempt workexecution.Attempt,
	startedRevision int64,
	startedProof workexecution.Input,
) (
	*agentpb.BackingChangeManagedPostgresRollbackSwitchRequest, error,
) {
	if !validManagedPostgresRollbackOriginalFenceScope(attempt, startedRevision, startedProof) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackSwitchRequest{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), StartedRevision: startedRevision,
		StartedProof: managedEndpointWireReference(startedProof)}, nil
}

func OpenManagedPostgresRollbackSwitchRequest(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchRequest,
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
	proof := managedEndpointInput(wire.GetStartedProof())
	if !validManagedPostgresRollbackOriginalFenceScope(attempt, wire.GetStartedRevision(), proof) {
		return workexecution.Attempt{}, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, wire.GetStartedRevision(), proof, nil
}

func EncodeManagedPostgresRollbackSwitchGrant(request *agentpb.BackingChangeManagedPostgresRollbackSwitchRequest,
	snapshot ManagedPostgresRollbackAssignment, admission ManagedPostgresRollbackSwitchAdmission,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchGrant, error) {
	if admission.Takeover != nil {
		return nil, invalidBackingChangeDelivery()
	}
	return encodeManagedPostgresRollbackSwitchGrant(request, snapshot, admission)
}

func encodeManagedPostgresRollbackSwitchGrant(request *agentpb.BackingChangeManagedPostgresRollbackSwitchRequest,
	snapshot ManagedPostgresRollbackAssignment, admission ManagedPostgresRollbackSwitchAdmission,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchGrant, error) {
	attempt, revision, proof, err := OpenManagedPostgresRollbackSwitchRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	if err != nil || !validManagedPostgresRollbackSwitchGrant(attempt, snapshot, revision, proof, admission) {
		return nil, invalidBackingChangeDelivery()
	}
	effect := admission.Effect
	wire := &agentpb.BackingChangeManagedPostgresRollbackSwitchGrant{Accepted: proto.CloneOf(request),
		Effect: &agentpb.BackingChangeManagedPostgresRollbackSwitchEffect{
			Plan:           managedEndpointWireReference(effect.Plan),
			TargetRuntime:  managedEndpointWireReference(effect.Target.Runtime),
			TargetVolumeId: effect.Target.VolumeID,
			After: managedEndpointWireReference(
				effect.After,
			),
			ExpectedEndpointEpoch: effect.ExpectedEndpointEpoch,
			EndpointEpoch:         effect.EndpointEpoch,
		},
		GrantRevision: admission.Revision, DispatchRevision: admission.DispatchRevision,
		AdmittedAtUnixNano: admission.AdmittedAt.UnixNano(), Replay: admission.Replay,
		OriginalArtifact: bytes.Clone(admission.OriginalArtifact)}
	if admission.Takeover != nil {
		wire.Takeover = encodeManagedPostgresRollbackSwitchTakeoverScope(proto.CloneOf(request), *admission.Takeover)
	}
	return wire, nil
}

// OpenManagedPostgresRollbackSwitchGrant opens the exact reserved reverse
// switch. An initially reserved switch still needs activation after readiness.
// Artifact bytes are borrowed until the caller clears the grant.
func OpenManagedPostgresRollbackSwitchGrant(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchGrant,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackSwitchRequest,
	snapshot ManagedPostgresRollbackAssignment,
) (ManagedPostgresRollbackSwitchAdmission, error) {
	if wire.GetTakeover() != nil {
		return ManagedPostgresRollbackSwitchAdmission{}, invalidBackingChangeDelivery()
	}
	return openManagedPostgresRollbackSwitchGrant(wire, expectedRequest, snapshot)
}

func openManagedPostgresRollbackSwitchGrant(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchGrant,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackSwitchRequest,
	snapshot ManagedPostgresRollbackAssignment,
) (ManagedPostgresRollbackSwitchAdmission, error) {
	var zero ManagedPostgresRollbackSwitchAdmission
	if wire == nil || len(wire.GetOriginalArtifact()) == 0 || len(wire.GetOriginalArtifact()) > MaximumPlanBytes ||
		RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedRequest) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, revision, proof, err := OpenManagedPostgresRollbackSwitchRequest(
		expectedRequest,
		rollbackEchoIdentity(expectedRequest.GetAttempt()),
	)
	if err != nil {
		return zero, err
	}
	body := wire.GetEffect()
	effect := backingchange.RollbackEffect{
		Plan:     managedEndpointInput(body.GetPlan()),
		Sequence: 4,
		Step:     backingchange.SwitchToOriginal,
		Target: backingchange.RuntimeGeneration{
			Runtime:  managedEndpointInput(body.GetTargetRuntime()),
			VolumeID: body.GetTargetVolumeId(),
		},
		After: managedEndpointInput(
			body.GetAfter(),
		),
		ExpectedEndpointEpoch: body.GetExpectedEndpointEpoch(),
		EndpointEpoch:         body.GetEndpointEpoch(),
	}
	admission := ManagedPostgresRollbackSwitchAdmission{
		Effect:           effect,
		Revision:         wire.GetGrantRevision(),
		DispatchRevision: wire.GetDispatchRevision(),
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
			UTC(),
		Replay:           wire.GetReplay(),
		OriginalArtifact: wire.GetOriginalArtifact(),
	}
	if takeover := wire.GetTakeover(); takeover != nil {
		_, scope, _, _, err := openManagedPostgresRollbackSwitchTakeoverScope(
			takeover,
			managedRollbackSwitchTakeoverActor(takeover),
		)
		if err != nil || !proto.Equal(takeover.GetOriginal(), expectedRequest) {
			return zero, invalidBackingChangeDelivery()
		}
		admission.Takeover = &scope
	}
	if !validManagedPostgresRollbackSwitchGrant(attempt, snapshot, revision, proof, admission) {
		return zero, invalidBackingChangeDelivery()
	}
	return admission, nil
}

func ClearManagedPostgresRollbackSwitchGrant(wire *agentpb.BackingChangeManagedPostgresRollbackSwitchGrant) {
	if wire != nil {
		clear(wire.OriginalArtifact)
		wire.OriginalArtifact = nil
	}
}

func EncodeManagedPostgresRollbackSwitchDispatchRequest(
	request *agentpb.BackingChangeManagedPostgresRollbackSwitchRequest,
	grantRevision int64,
) (
	*agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchRequest, error,
) {
	wire := &agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchRequest{
		SwitchRequest: proto.CloneOf(request),
		GrantRevision: grantRevision,
	}
	if _, _, err := OpenManagedPostgresRollbackSwitchDispatchRequest(wire, rollbackEchoIdentity(request.GetAttempt())); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackSwitchDispatchRequest(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchRequest,
	identity workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackSwitchDispatch, error) {
	var zero ManagedPostgresRollbackSwitchDispatch
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, started, proof, err := OpenManagedPostgresRollbackSwitchRequest(wire.GetSwitchRequest(), identity)
	if err != nil || !validPostgresRollbackAckRevision(started, wire.GetGrantRevision()) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, ManagedPostgresRollbackSwitchDispatch{
		StartedRevision: started,
		StartedProof:    proof,
		GrantRevision:   wire.GetGrantRevision(),
	}, nil
}

func EncodeManagedPostgresRollbackSwitchDispatchAck(
	request *agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchRequest,
	revision int64,
	replay bool,
) (
	*agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchAck, error,
) {
	wire := &agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchAck{
		Accepted:         proto.CloneOf(request),
		DispatchRevision: revision,
		Replay:           replay,
	}
	if _, _, err := OpenManagedPostgresRollbackSwitchDispatchAck(wire, request); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackSwitchDispatchAck(wire *agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchAck,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackSwitchDispatchRequest,
) (int64, bool, error) {
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedRequest) ||
		!validPostgresRollbackAckRevision(expectedRequest.GetGrantRevision(), wire.GetDispatchRevision()) {
		return 0, false, invalidBackingChangeDelivery()
	}
	if _, _, err := OpenManagedPostgresRollbackSwitchDispatchRequest(expectedRequest,
		rollbackEchoIdentity(expectedRequest.GetSwitchRequest().GetAttempt())); err != nil {
		return 0, false, err
	}
	return wire.GetDispatchRevision(), wire.GetReplay(), nil
}

// ManagedPostgresRollbackSwitchEffect reconstructs the acknowledged Start from
// the previous receipts, then derives the exact next reverse-epoch effect.
func ManagedPostgresRollbackSwitchEffect(
	snapshot ManagedPostgresRollbackAssignment,
) (backingchange.RollbackEffect, error) {
	progress, err := managedPostgresRollbackSwitchProgress(snapshot)
	if err != nil {
		return backingchange.RollbackEffect{}, err
	}
	return *progress.Pending, nil
}

func managedPostgresRollbackSwitchProgress(
	snapshot ManagedPostgresRollbackAssignment,
) (backingchange.RollbackCutover, error) {
	var zero backingchange.RollbackCutover
	started := snapshot.Started
	if started == nil || started.GrantRevision <= snapshot.OriginalVerificationRevision ||
		snapshot.StartedRevision <= started.GrantRevision ||
		started.VerificationRevision != snapshot.OriginalVerificationRevision ||
		started.VerificationProof != snapshot.OriginalVerificationProof ||
		snapshot.StartedProof.ID != snapshot.Progress.Plan.ID ||
		snapshot.StartedProof == snapshot.OriginalVerificationProof ||
		snapshot.StartedProof == snapshot.FenceProof {
		return zero, invalidBackingChangeDelivery()
	}
	enable, err := managedPostgresRollbackEnableProgress(snapshot)
	if err != nil {
		return zero, err
	}
	verified, err := enable.Acknowledge(snapshot.Plan, backingchange.RollbackReceipt{
		Effect: *enable.Pending, Observed: enable.Pending.Target, Proof: snapshot.StartedProof,
	})
	if err != nil {
		return zero, err
	}
	return verified.Begin(snapshot.Plan)
}

func validManagedPostgresRollbackSwitchGrant(attempt workexecution.Attempt, snapshot ManagedPostgresRollbackAssignment,
	startedRevision int64, startedProof workexecution.Input, admission ManagedPostgresRollbackSwitchAdmission,
) bool {
	if startedRevision != snapshot.StartedRevision || startedProof != snapshot.StartedProof ||
		admission.DispatchRevision != 0 && (!admission.Replay || admission.DispatchRevision <= admission.Revision) ||
		!validManagedPostgresRollbackSwitchAdmission(attempt, snapshot, admission) {
		return false
	}
	return len(admission.OriginalArtifact) <= MaximumPlanBytes &&
		matchesManagedPostgresOriginalArtifact(admission.OriginalArtifact, snapshot.Original)
}

func validManagedPostgresRollbackSwitchAdmission(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackSwitchAdmission,
) bool {
	if scope := admission.Takeover; scope != nil {
		revision, at := scope.AnchorRevision, scope.AnchorAt
		if revision == snapshot.StartedRevision {
			revision, at = scope.Recovery.Revision, scope.Recovery.AdmittedAt
		}
		return admission.Replay && admission.Revision == revision &&
			canonicalManagedPostgresRollbackInstant(admission.AdmittedAt) &&
			admission.AdmittedAt.Equal(at) &&
			admission.DispatchRevision > scope.Recovery.Revision &&
			ValidateManagedPostgresRollbackSwitchTakeover(attempt, snapshot, admission.Effect, *scope) == nil
	}
	if snapshot.Started == nil || snapshot.OriginalVerified == nil ||
		validateManagedPostgresRollbackOriginalObservation(attempt, snapshot, *snapshot.OriginalVerified) != nil ||
		validateManagedPostgresRollbackStartedReadback(attempt, snapshot, *snapshot.Started) != nil {
		return false
	}
	effect, err := ManagedPostgresRollbackSwitchEffect(snapshot)
	reverse := snapshot.Authority.Reverse
	return err == nil && admission.Effect == effect && effect.ExpectedEndpointEpoch == reverse.Before.Generation &&
		effect.EndpointEpoch == reverse.After.Generation &&
		validManagedPostgresRollbackFenceGrant(
			attempt,
			snapshot.StartedRevision,
			admission.Revision,
			admission.AdmittedAt,
		) &&
		!admission.AdmittedAt.Before(snapshot.Started.ObservedAt)
}
