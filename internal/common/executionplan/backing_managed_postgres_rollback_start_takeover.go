package executionplan

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const ManagedPostgresRollbackStartTakeoverExchangeKind = "backing_change_managed_postgres_rollback_start_takeover"

type ManagedPostgresRollbackStartTakeoverScope struct {
	Recovery       ManagedPostgresRollbackServingRecovery `json:"recovery"`
	AnchorRevision int64                                  `json:"anchor_revision"`
	AnchorAt       time.Time                              `json:"anchor_at"`
}

func EncodeManagedPostgresRollbackStartTakeoverDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	scope ManagedPostgresRollbackStartTakeoverScope,
	artifact []byte,
) (*agentpb.BackingChangeManagedPostgresRollbackStartTakeoverDelivery, error) {
	request, err := EncodeManagedPostgresRollbackEnableRequest(
		attempt,
		snapshot.OriginalVerificationRevision,
		snapshot.OriginalVerificationProof,
	)
	if err != nil {
		return nil, err
	}
	if !validManagedPostgresRollbackStartTakeoverDelivery(attempt, snapshot, scope, artifact) {
		return nil, invalidBackingChangeDelivery()
	}
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackStartTakeoverDelivery{
		Scope: encodeManagedPostgresRollbackStartTakeoverScope(
			request,
			scope,
		), Assignment: assignment, OriginalArtifact: bytes.Clone(artifact),
	}, nil
}

// OpenManagedPostgresRollbackStartTakeoverDelivery borrows artifact bytes
// until the caller clears the delivery. It supplies readback authority only.
func OpenManagedPostgresRollbackStartTakeoverDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverDelivery,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, ManagedPostgresRollbackStartTakeoverScope, []byte, error) {
	var zeroAssignment ManagedPostgresRollbackAssignment
	var zeroScope ManagedPostgresRollbackStartTakeoverScope
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroScope, nil, invalidBackingChangeDelivery()
	}
	attempt, scope, verified, proof, err := openManagedPostgresRollbackStartTakeoverScope(
		wire.GetScope(),
		authenticated,
	)
	if err != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroScope, nil, err
	}
	assigned, snapshot, err := OpenManagedPostgresRollbackAssignment(wire.GetAssignment(), attempt.Executor)
	if err != nil || assigned.StartedAt == nil || !workexecution.SameAssignment(attempt, assigned) ||
		!attempt.StartedAt.Equal(*assigned.StartedAt) ||
		snapshot.OriginalVerificationRevision != verified ||
		snapshot.OriginalVerificationProof != proof ||
		!validManagedPostgresRollbackStartTakeoverDelivery(attempt, snapshot, scope, wire.GetOriginalArtifact()) {
		return workexecution.Attempt{}, zeroAssignment, zeroScope, nil, invalidBackingChangeDelivery()
	}
	return attempt, snapshot, scope, wire.GetOriginalArtifact(), nil
}

func ClearManagedPostgresRollbackStartTakeoverDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverDelivery,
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

func EncodeManagedPostgresRollbackStartTakeoverRequest(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	scope ManagedPostgresRollbackStartTakeoverScope,
) (*agentpb.BackingChangeManagedPostgresRollbackStartTakeoverRequest, error) {
	effect, err := ManagedPostgresRollbackEnableEffect(snapshot)
	if err != nil {
		return nil, err
	}
	if err := ValidateManagedPostgresRollbackStartTakeover(attempt, snapshot, effect, scope); err != nil {
		return nil, err
	}
	original, err := EncodeManagedPostgresRollbackEnableRequest(
		attempt,
		snapshot.OriginalVerificationRevision,
		snapshot.OriginalVerificationProof,
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackStartTakeoverRequest{
		Scope: encodeManagedPostgresRollbackStartTakeoverScope(original, scope),
	}, nil
}

// OpenManagedPostgresRollbackStartTakeoverRequest checks the authenticated
// wire shape. The caller must reopen the committed checkpoint, exact lease
// and absent dispatch before issuing an authorization.
func OpenManagedPostgresRollbackStartTakeoverRequest(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackStartTakeoverScope, error) {
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, ManagedPostgresRollbackStartTakeoverScope{}, invalidBackingChangeDelivery()
	}
	attempt, scope, _, _, err := openManagedPostgresRollbackStartTakeoverScope(wire.GetScope(), authenticated)
	return attempt, scope, err
}

func EncodeManagedPostgresRollbackStartTakeoverAck(
	request *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverRequest,
	dispatchRevision int64,
	fresh bool,
	delivery ...*agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryDelivery,
) (*agentpb.BackingChangeManagedPostgresRollbackStartTakeoverAck, error) {
	if len(delivery) > 1 {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackStartTakeoverAck{
		Accepted:         proto.CloneOf(request),
		DispatchRevision: dispatchRevision,
		Fresh:            fresh,
	}
	if len(delivery) == 1 {
		wire.StartedRecovery = proto.CloneOf(delivery[0])
	}
	if _, _, err := OpenManagedPostgresRollbackStartTakeoverAck(wire, request); err != nil {
		ClearManagedPostgresRollbackStartTakeoverAck(wire)
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackStartTakeoverAck(wire *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverAck,
	expected *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverRequest,
) (int64, bool, error) {
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expected) {
		return 0, false, invalidBackingChangeDelivery()
	}
	actor := managedRollbackStartTakeoverActor(expected.GetScope())
	_, scope, err := OpenManagedPostgresRollbackStartTakeoverRequest(expected, actor)
	if err != nil || wire.GetDispatchRevision() <= scope.Recovery.Revision {
		return 0, false, invalidBackingChangeDelivery()
	}
	if next := wire.GetStartedRecovery(); next != nil {
		nextScope := next.GetScope()
		_, _, admission, lease, err := OpenManagedPostgresRollbackStartedRecoveryDelivery(next, actor)
		if err != nil || !proto.Equal(nextScope.GetOriginal(), expected.GetScope().GetOriginal()) ||
			admission.Revision != wire.GetDispatchRevision() || lease.AdmittedAt.Before(scope.Recovery.AdmittedAt) ||
			admission.Takeover == nil || *admission.Takeover != scope {
			return 0, false, invalidBackingChangeDelivery()
		}
	}
	return wire.GetDispatchRevision(), wire.GetFresh(), nil
}

func ClearManagedPostgresRollbackStartTakeoverAck(wire *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverAck) {
	if next := wire.GetStartedRecovery(); next != nil {
		ClearManagedPostgresRollbackStartedRecoveryDelivery(next)
		wire.StartedRecovery = nil
	}
}

func validManagedPostgresRollbackStartTakeoverDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	scope ManagedPostgresRollbackStartTakeoverScope,
	artifact []byte,
) bool {
	if len(artifact) > MaximumPlanBytes || !matchesManagedPostgresOriginalArtifact(artifact, snapshot.Original) {
		return false
	}
	effect, err := ManagedPostgresRollbackEnableEffect(snapshot)
	return err == nil && ValidateManagedPostgresRollbackStartTakeover(attempt, snapshot, effect, scope) == nil
}

// ValidateManagedPostgresRollbackStartTakeover reopens the exact verification
// checkpoint. The caller must enforce the durable lease and absent prior grant
// before admitting the one Start effect.
func ValidateManagedPostgresRollbackStartTakeover(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	effect backingchange.RollbackEffect,
	scope ManagedPostgresRollbackStartTakeoverScope,
) error {
	verified := snapshot.OriginalVerified
	if verified == nil || snapshot.CheckpointRevision != snapshot.OriginalVerificationRevision ||
		snapshot.Started != nil ||
		!scope.valid(attempt, scope.Recovery.Actor, snapshot.OriginalVerificationRevision) ||
		scope.AnchorAt.Before(verified.ObservedAt) ||
		validateManagedPostgresRollbackOriginalObservation(attempt, snapshot, *verified) != nil {
		return invalidBackingChangeDelivery()
	}
	expected, err := ManagedPostgresRollbackEnableEffect(snapshot)
	if err != nil || effect != expected {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func (scope ManagedPostgresRollbackStartTakeoverScope) valid(
	attempt workexecution.Attempt,
	identity workexecution.Identity,
	verified int64,
) bool {
	return scope.AnchorRevision == verified && scope.Recovery.valid(attempt, identity, scope.AnchorRevision) &&
		canonicalManagedPostgresRollbackInstant(scope.AnchorAt) && !scope.AnchorAt.Before(*attempt.StartedAt) &&
		!scope.Recovery.AdmittedAt.Before(scope.AnchorAt)
}

func encodeManagedPostgresRollbackStartTakeoverScope(
	original *agentpb.BackingChangeManagedPostgresRollbackEnableRequest,
	scope ManagedPostgresRollbackStartTakeoverScope,
) *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverScope {
	recovery := scope.Recovery
	return &agentpb.BackingChangeManagedPostgresRollbackStartTakeoverScope{Original: original,
		ActorHostId: recovery.Actor.HostID, ActorAgentId: recovery.Actor.AgentID, ActorGeneration: recovery.Actor.Generation,
		RecoveryRevision: recovery.Revision, AdmittedAtUnixNano: recovery.AdmittedAt.UnixNano(), ExpiresAtUnixNano: recovery.ExpiresAt.UnixNano(),
		AnchorRevision: scope.AnchorRevision, AnchorAtUnixNano: scope.AnchorAt.UnixNano()}
}

func openManagedPostgresRollbackStartTakeoverScope(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverScope,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackStartTakeoverScope, int64, workexecution.Input, error) {
	request := wire.GetOriginal()
	attempt, verified, proof, err := OpenManagedPostgresRollbackEnableRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	scope := ManagedPostgresRollbackStartTakeoverScope{
		AnchorRevision: wire.GetAnchorRevision(),
		AnchorAt:       time.Unix(0, wire.GetAnchorAtUnixNano()).UTC(),
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:    managedRollbackStartTakeoverActor(wire),
			Revision: wire.GetRecoveryRevision(),
			AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
				UTC(),
			ExpiresAt: time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
		},
	}
	if err != nil || !scope.valid(attempt, authenticated, verified) {
		return workexecution.Attempt{}, ManagedPostgresRollbackStartTakeoverScope{}, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, scope, verified, proof, nil
}

func managedRollbackStartTakeoverActor(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverScope,
) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetActorHostId(),
		AgentID:    wire.GetActorAgentId(),
		Generation: wire.GetActorGeneration(),
	}
}
