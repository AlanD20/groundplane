package executionplan

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const ManagedPostgresRollbackPolicyTakeoverExchangeKind = "backing_change_managed_postgres_rollback_policy_takeover"

type ManagedPostgresRollbackPolicyTakeoverScope struct {
	Recovery       ManagedPostgresRollbackServingRecovery
	AnchorRevision int64
	AnchorAt       time.Time
}

func EncodeManagedPostgresRollbackPolicyTakeoverDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	scope ManagedPostgresRollbackPolicyTakeoverScope,
	artifact []byte,
) (*agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverDelivery, error) {
	request, err := EncodeManagedPostgresRollbackServingRequest(attempt, snapshot.SwitchRevision, snapshot.SwitchProof)
	if err != nil {
		return nil, err
	}
	if !validManagedPostgresRollbackPolicyTakeoverDelivery(snapshot, scope, artifact) ||
		!scope.valid(attempt, scope.Recovery.Actor, snapshot.SwitchRevision) {
		return nil, invalidBackingChangeDelivery()
	}
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverDelivery{
		Scope: encodeManagedPostgresRollbackPolicyTakeoverScope(
			request,
			scope,
		), Assignment: assignment, OriginalArtifact: bytes.Clone(artifact),
	}, nil
}

// OpenManagedPostgresRollbackPolicyTakeoverDelivery borrows artifact bytes
// until the caller clears the delivery. It supplies readback authority only.
func OpenManagedPostgresRollbackPolicyTakeoverDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverDelivery,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, ManagedPostgresRollbackPolicyTakeoverScope, []byte, error) {
	var zeroAssignment ManagedPostgresRollbackAssignment
	var zeroScope ManagedPostgresRollbackPolicyTakeoverScope
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroScope, nil, invalidBackingChangeDelivery()
	}
	attempt, scope, switched, proof, err := openManagedPostgresRollbackPolicyTakeoverScope(
		wire.GetScope(),
		authenticated,
	)
	if err != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroScope, nil, err
	}
	assigned, snapshot, err := OpenManagedPostgresRollbackAssignment(wire.GetAssignment(), attempt.Executor)
	if err != nil || assigned.StartedAt == nil || !workexecution.SameAssignment(attempt, assigned) ||
		!attempt.StartedAt.Equal(*assigned.StartedAt) ||
		snapshot.SwitchRevision != switched ||
		snapshot.SwitchProof != proof ||
		!validManagedPostgresRollbackPolicyTakeoverDelivery(snapshot, scope, wire.GetOriginalArtifact()) {
		return workexecution.Attempt{}, zeroAssignment, zeroScope, nil, invalidBackingChangeDelivery()
	}
	return attempt, snapshot, scope, wire.GetOriginalArtifact(), nil
}

func ClearManagedPostgresRollbackPolicyTakeoverDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverDelivery,
) {
	if wire == nil {
		return
	}
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.ManagedPostgresRollback)
		wire.Assignment = nil
	}
	clear(wire.OriginalArtifact)
	wire.OriginalArtifact = nil
}

func EncodeManagedPostgresRollbackPolicyTakeoverRequest(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	scope ManagedPostgresRollbackPolicyTakeoverScope,
	before ManagedPostgresRollbackServingReadback,
) (*agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverRequest, error) {
	effect, err := ManagedPostgresRollbackServingEffect(snapshot)
	if err != nil {
		return nil, err
	}
	if err := ValidateManagedPostgresRollbackPolicyTakeoverBefore(attempt, snapshot, effect, scope.AnchorRevision, scope.AnchorAt, scope.Recovery, before); err != nil {
		return nil, err
	}
	original, err := EncodeManagedPostgresRollbackServingRequest(attempt, snapshot.SwitchRevision, snapshot.SwitchProof)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverRequest{
		Scope: encodeManagedPostgresRollbackPolicyTakeoverScope(
			original,
			scope,
		), Before: encodeManagedPostgresRollbackServingReadback(before),
	}, nil
}

// OpenManagedPostgresRollbackPolicyTakeoverRequest checks the authenticated
// wire shape. The caller must reopen the committed checkpoint, exact lease
// and absent dispatch before issuing an authorization.
func OpenManagedPostgresRollbackPolicyTakeoverRequest(
	wire *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackPolicyTakeoverScope, ManagedPostgresRollbackServingReadback, error) {
	var zeroScope ManagedPostgresRollbackPolicyTakeoverScope
	var zeroBefore ManagedPostgresRollbackServingReadback
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zeroScope, zeroBefore, invalidBackingChangeDelivery()
	}
	attempt, scope, _, _, err := openManagedPostgresRollbackPolicyTakeoverScope(wire.GetScope(), authenticated)
	if err != nil {
		return workexecution.Attempt{}, zeroScope, zeroBefore, err
	}
	before, err := openManagedPostgresRollbackServingReadback(wire.GetBefore())
	if err != nil || before.Policy != (backingchange.RestartPolicy{Name: "no"}) ||
		before.OriginalStartedAt.Before(*attempt.StartedAt) ||
		before.ObservedAt.Before(scope.Recovery.AdmittedAt) || !before.ObservedAt.Before(scope.Recovery.ExpiresAt) {
		return workexecution.Attempt{}, zeroScope, zeroBefore, invalidBackingChangeDelivery()
	}
	return attempt, scope, before, nil
}

func EncodeManagedPostgresRollbackPolicyTakeoverAck(
	request *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverRequest,
	dispatchRevision int64,
	fresh bool,
	delivery ...*agentpb.BackingChangeManagedPostgresRollbackServingRecoveryDelivery,
) (*agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverAck, error) {
	if len(delivery) > 1 {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverAck{
		Accepted:         proto.CloneOf(request),
		DispatchRevision: dispatchRevision,
		Fresh:            fresh,
	}
	if len(delivery) == 1 {
		wire.ServingRecovery = proto.CloneOf(delivery[0])
	}
	if _, _, err := OpenManagedPostgresRollbackPolicyTakeoverAck(wire, request); err != nil {
		ClearManagedPostgresRollbackPolicyTakeoverAck(wire)
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackPolicyTakeoverAck(wire *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverAck,
	expected *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverRequest,
) (int64, bool, error) {
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expected) {
		return 0, false, invalidBackingChangeDelivery()
	}
	actor := managedRollbackPolicyTakeoverActor(expected.GetScope())
	_, scope, before, err := OpenManagedPostgresRollbackPolicyTakeoverRequest(expected, actor)
	if err != nil || wire.GetDispatchRevision() <= scope.Recovery.Revision {
		return 0, false, invalidBackingChangeDelivery()
	}
	if next := wire.GetServingRecovery(); next != nil {
		nextScope := next.GetScope()
		_, _, admission, lease, err := OpenManagedPostgresRollbackServingRecoveryDelivery(next, actor)
		if err != nil || !proto.Equal(nextScope.GetOriginal(), expected.GetScope().GetOriginal()) ||
			admission.DispatchRevision != wire.GetDispatchRevision() || lease.AdmittedAt.Before(before.ObservedAt) ||
			admission.Takeover == nil || *admission.Takeover != scope || admission.Before == nil || *admission.Before != before {
			return 0, false, invalidBackingChangeDelivery()
		}
	}
	return wire.GetDispatchRevision(), wire.GetFresh(), nil
}

func ClearManagedPostgresRollbackPolicyTakeoverAck(
	wire *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverAck,
) {
	if next := wire.GetServingRecovery(); next != nil {
		ClearManagedPostgresRollbackServingRecoveryDelivery(next)
		wire.ServingRecovery = nil
	}
}

func validManagedPostgresRollbackPolicyTakeoverDelivery(
	snapshot ManagedPostgresRollbackAssignment,
	scope ManagedPostgresRollbackPolicyTakeoverScope,
	artifact []byte,
) bool {
	if snapshot.Switched == nil || snapshot.Serving != nil || snapshot.CheckpointRevision != snapshot.SwitchRevision ||
		scope.AnchorAt.Before(snapshot.Switched.ObservedAt) || len(artifact) > MaximumPlanBytes ||
		!matchesManagedPostgresOriginalArtifact(artifact, snapshot.Original) {
		return false
	}
	_, err := ManagedPostgresRollbackServingEffect(snapshot)
	return err == nil
}

func (scope ManagedPostgresRollbackPolicyTakeoverScope) valid(
	attempt workexecution.Attempt,
	identity workexecution.Identity,
	switched int64,
) bool {
	return scope.AnchorRevision >= switched && scope.Recovery.valid(attempt, identity, scope.AnchorRevision) &&
		canonicalManagedPostgresRollbackInstant(scope.AnchorAt) && !scope.AnchorAt.Before(*attempt.StartedAt) &&
		!scope.Recovery.AdmittedAt.Before(scope.AnchorAt)
}

func encodeManagedPostgresRollbackPolicyTakeoverScope(
	original *agentpb.BackingChangeManagedPostgresRollbackServingRequest,
	scope ManagedPostgresRollbackPolicyTakeoverScope,
) *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverScope {
	recovery := scope.Recovery
	return &agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverScope{Original: original,
		ActorHostId: recovery.Actor.HostID, ActorAgentId: recovery.Actor.AgentID, ActorGeneration: recovery.Actor.Generation,
		RecoveryRevision: recovery.Revision, AdmittedAtUnixNano: recovery.AdmittedAt.UnixNano(), ExpiresAtUnixNano: recovery.ExpiresAt.UnixNano(),
		AnchorRevision: scope.AnchorRevision, AnchorAtUnixNano: scope.AnchorAt.UnixNano()}
}

func openManagedPostgresRollbackPolicyTakeoverScope(
	wire *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverScope,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackPolicyTakeoverScope, int64, workexecution.Input, error) {
	request := wire.GetOriginal()
	attempt, switched, proof, err := OpenManagedPostgresRollbackServingRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	scope := ManagedPostgresRollbackPolicyTakeoverScope{
		AnchorRevision: wire.GetAnchorRevision(),
		AnchorAt:       time.Unix(0, wire.GetAnchorAtUnixNano()).UTC(),
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:    managedRollbackPolicyTakeoverActor(wire),
			Revision: wire.GetRecoveryRevision(),
			AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
				UTC(),
			ExpiresAt: time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
		},
	}
	if err != nil || !scope.valid(attempt, authenticated, switched) {
		return workexecution.Attempt{}, ManagedPostgresRollbackPolicyTakeoverScope{}, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, scope, switched, proof, nil
}

func managedRollbackPolicyTakeoverActor(
	wire *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverScope,
) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetActorHostId(),
		AgentID:    wire.GetActorAgentId(),
		Generation: wire.GetActorGeneration(),
	}
}
