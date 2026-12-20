package executionplan

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const ManagedPostgresRollbackSwitchTakeoverExchangeKind = "backing_change_managed_postgres_rollback_switch_takeover"

type ManagedPostgresRollbackSwitchTakeoverScope struct {
	Recovery       ManagedPostgresRollbackServingRecovery
	AnchorRevision int64
	AnchorAt       time.Time
}

func EncodeManagedPostgresRollbackSwitchTakeoverDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	scope ManagedPostgresRollbackSwitchTakeoverScope,
	artifact []byte,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverDelivery, error) {
	request, err := EncodeManagedPostgresRollbackSwitchRequest(attempt, snapshot.StartedRevision, snapshot.StartedProof)
	if err != nil {
		return nil, err
	}
	if !validManagedPostgresRollbackSwitchTakeoverDelivery(attempt, snapshot, scope, artifact) {
		return nil, invalidBackingChangeDelivery()
	}
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverDelivery{
		Scope: encodeManagedPostgresRollbackSwitchTakeoverScope(
			request,
			scope,
		), Assignment: assignment, OriginalArtifact: bytes.Clone(artifact),
	}, nil
}

// OpenManagedPostgresRollbackSwitchTakeoverDelivery borrows artifact bytes
// until the caller clears the delivery. It supplies readback authority only.
func OpenManagedPostgresRollbackSwitchTakeoverDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverDelivery,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, ManagedPostgresRollbackSwitchTakeoverScope, []byte, error) {
	var zeroAssignment ManagedPostgresRollbackAssignment
	var zeroScope ManagedPostgresRollbackSwitchTakeoverScope
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroScope, nil, invalidBackingChangeDelivery()
	}
	attempt, scope, started, proof, err := openManagedPostgresRollbackSwitchTakeoverScope(
		wire.GetScope(),
		authenticated,
	)
	if err != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroScope, nil, err
	}
	assigned, snapshot, err := OpenManagedPostgresRollbackAssignment(wire.GetAssignment(), attempt.Executor)
	if err != nil || assigned.StartedAt == nil || !workexecution.SameAssignment(attempt, assigned) ||
		!attempt.StartedAt.Equal(*assigned.StartedAt) ||
		snapshot.StartedRevision != started ||
		snapshot.StartedProof != proof ||
		!validManagedPostgresRollbackSwitchTakeoverDelivery(attempt, snapshot, scope, wire.GetOriginalArtifact()) {
		return workexecution.Attempt{}, zeroAssignment, zeroScope, nil, invalidBackingChangeDelivery()
	}
	return attempt, snapshot, scope, wire.GetOriginalArtifact(), nil
}

func ClearManagedPostgresRollbackSwitchTakeoverDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverDelivery,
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

func EncodeManagedPostgresRollbackSwitchTakeoverRequest(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	scope ManagedPostgresRollbackSwitchTakeoverScope,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverRequest, error) {
	effect, err := ManagedPostgresRollbackSwitchEffect(snapshot)
	if err != nil {
		return nil, err
	}
	if err := ValidateManagedPostgresRollbackSwitchTakeover(attempt, snapshot, effect, scope); err != nil {
		return nil, err
	}
	original, err := EncodeManagedPostgresRollbackSwitchRequest(
		attempt,
		snapshot.StartedRevision,
		snapshot.StartedProof,
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverRequest{
		Scope: encodeManagedPostgresRollbackSwitchTakeoverScope(original, scope),
	}, nil
}

// OpenManagedPostgresRollbackSwitchTakeoverRequest checks the authenticated
// wire shape. The caller must reopen the committed checkpoint, exact lease
// and absent dispatch before issuing an authorization.
func OpenManagedPostgresRollbackSwitchTakeoverRequest(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackSwitchTakeoverScope, error) {
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, ManagedPostgresRollbackSwitchTakeoverScope{}, invalidBackingChangeDelivery()
	}
	attempt, scope, _, _, err := openManagedPostgresRollbackSwitchTakeoverScope(wire.GetScope(), authenticated)
	return attempt, scope, err
}

func EncodeManagedPostgresRollbackSwitchTakeoverAck(
	request *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverRequest,
	dispatchRevision int64,
	fresh bool,
	delivery ...*agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryDelivery,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverAck, error) {
	if len(delivery) > 1 {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverAck{
		Accepted:         proto.CloneOf(request),
		DispatchRevision: dispatchRevision,
		Fresh:            fresh,
	}
	if len(delivery) == 1 {
		wire.SwitchRecovery = proto.CloneOf(delivery[0])
	}
	if _, _, err := OpenManagedPostgresRollbackSwitchTakeoverAck(wire, request); err != nil {
		ClearManagedPostgresRollbackSwitchTakeoverAck(wire)
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackSwitchTakeoverAck(wire *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverAck,
	expected *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverRequest,
) (int64, bool, error) {
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expected) {
		return 0, false, invalidBackingChangeDelivery()
	}
	actor := managedRollbackSwitchTakeoverActor(expected.GetScope())
	_, scope, err := OpenManagedPostgresRollbackSwitchTakeoverRequest(expected, actor)
	if err != nil || wire.GetDispatchRevision() <= scope.Recovery.Revision {
		return 0, false, invalidBackingChangeDelivery()
	}
	if next := wire.GetSwitchRecovery(); next != nil {
		nextScope := next.GetScope()
		_, _, admission, lease, err := OpenManagedPostgresRollbackSwitchRecoveryDelivery(next, actor)
		if err != nil || !proto.Equal(nextScope.GetOriginal(), expected.GetScope().GetOriginal()) ||
			admission.DispatchRevision != wire.GetDispatchRevision() || lease.AdmittedAt.Before(scope.Recovery.AdmittedAt) ||
			admission.Takeover == nil || *admission.Takeover != scope {
			return 0, false, invalidBackingChangeDelivery()
		}
	}
	return wire.GetDispatchRevision(), wire.GetFresh(), nil
}

func ClearManagedPostgresRollbackSwitchTakeoverAck(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverAck,
) {
	if next := wire.GetSwitchRecovery(); next != nil {
		ClearManagedPostgresRollbackSwitchRecoveryDelivery(next)
		wire.SwitchRecovery = nil
	}
}

func validManagedPostgresRollbackSwitchTakeoverDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	scope ManagedPostgresRollbackSwitchTakeoverScope,
	artifact []byte,
) bool {
	if len(artifact) > MaximumPlanBytes || !matchesManagedPostgresOriginalArtifact(artifact, snapshot.Original) {
		return false
	}
	effect, err := ManagedPostgresRollbackSwitchEffect(snapshot)
	return err == nil && ValidateManagedPostgresRollbackSwitchTakeover(attempt, snapshot, effect, scope) == nil
}

// ValidateManagedPostgresRollbackSwitchTakeover reopens the prior Started
// checkpoint, pinned route and time-bounded lease. Dispatch still requires
// rechecking the durable anchor and exclusive write permission.
func ValidateManagedPostgresRollbackSwitchTakeover(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	effect backingchange.RollbackEffect,
	scope ManagedPostgresRollbackSwitchTakeoverScope,
) error {
	started := snapshot.Started
	if started == nil || snapshot.CheckpointRevision != snapshot.StartedRevision || snapshot.Switched != nil ||
		!scope.valid(
			attempt,
			scope.Recovery.Actor,
			snapshot.StartedRevision,
		) || scope.AnchorAt.Before(started.ObservedAt) ||
		snapshot.OriginalVerified == nil ||
		validateManagedPostgresRollbackOriginalObservation(attempt, snapshot, *snapshot.OriginalVerified) != nil ||
		validateManagedPostgresRollbackStartedReadback(attempt, snapshot, *started) != nil {
		return invalidBackingChangeDelivery()
	}
	expected, err := ManagedPostgresRollbackSwitchEffect(snapshot)
	if err != nil || effect != expected ||
		effect.ExpectedEndpointEpoch != snapshot.Authority.Reverse.Before.Generation || effect.EndpointEpoch != snapshot.Authority.Reverse.After.Generation {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func (scope ManagedPostgresRollbackSwitchTakeoverScope) valid(
	attempt workexecution.Attempt,
	identity workexecution.Identity,
	started int64,
) bool {
	return scope.AnchorRevision >= started && scope.Recovery.valid(attempt, identity, scope.AnchorRevision) &&
		canonicalManagedPostgresRollbackInstant(scope.AnchorAt) && !scope.AnchorAt.Before(*attempt.StartedAt) &&
		!scope.Recovery.AdmittedAt.Before(scope.AnchorAt)
}

func encodeManagedPostgresRollbackSwitchTakeoverScope(
	original *agentpb.BackingChangeManagedPostgresRollbackSwitchRequest,
	scope ManagedPostgresRollbackSwitchTakeoverScope,
) *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverScope {
	recovery := scope.Recovery
	return &agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverScope{Original: original,
		ActorHostId: recovery.Actor.HostID, ActorAgentId: recovery.Actor.AgentID, ActorGeneration: recovery.Actor.Generation,
		RecoveryRevision: recovery.Revision, AdmittedAtUnixNano: recovery.AdmittedAt.UnixNano(), ExpiresAtUnixNano: recovery.ExpiresAt.UnixNano(),
		AnchorRevision: scope.AnchorRevision, AnchorAtUnixNano: scope.AnchorAt.UnixNano()}
}

func openManagedPostgresRollbackSwitchTakeoverScope(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverScope,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackSwitchTakeoverScope, int64, workexecution.Input, error) {
	request := wire.GetOriginal()
	attempt, started, proof, err := OpenManagedPostgresRollbackSwitchRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	scope := ManagedPostgresRollbackSwitchTakeoverScope{
		AnchorRevision: wire.GetAnchorRevision(),
		AnchorAt:       time.Unix(0, wire.GetAnchorAtUnixNano()).UTC(),
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:    managedRollbackSwitchTakeoverActor(wire),
			Revision: wire.GetRecoveryRevision(),
			AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
				UTC(),
			ExpiresAt: time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
		},
	}
	if err != nil || !scope.valid(attempt, authenticated, started) {
		return workexecution.Attempt{}, ManagedPostgresRollbackSwitchTakeoverScope{}, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, scope, started, proof, nil
}

func managedRollbackSwitchTakeoverActor(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverScope,
) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetActorHostId(),
		AgentID:    wire.GetActorAgentId(),
		Generation: wire.GetActorGeneration(),
	}
}
