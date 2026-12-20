package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const ManagedPostgresRollbackShutdownTakeoverExchangeKind = "backing_change_managed_postgres_rollback_shutdown_takeover"

type ManagedPostgresRollbackShutdownTakeoverScope struct {
	Recovery           ManagedPostgresRollbackServingRecovery `json:"recovery"`
	GrantRevision      int64                                  `json:"grant_revision"`
	DisabledRevision   int64                                  `json:"disabled_revision"`
	PreflightRevision  int64                                  `json:"preflight_revision"`
	DisabledAdmittedAt time.Time                              `json:"disabled_admitted_at"`
}

func EncodeManagedPostgresRollbackShutdownTakeoverDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackFenceAdmission,
	scope ManagedPostgresRollbackShutdownTakeoverScope,
) (*agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverDelivery, error) {
	if err := ValidateManagedPostgresRollbackShutdownTakeover(attempt, snapshot, admission, scope); err != nil {
		return nil, err
	}
	request, err := EncodeManagedPostgresRollbackFenceGrantRequest(attempt, scope.PreflightRevision)
	if err != nil {
		return nil, err
	}
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		return nil, err
	}
	grant, err := EncodeManagedPostgresRollbackFenceGrant(
		request,
		admission.Effect,
		admission.Revision,
		admission.AdmittedAt,
		true,
	)
	if err != nil {
		clear(assignment.ManagedPostgresRollback)
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverDelivery{
		Scope: encodeManagedPostgresRollbackShutdownTakeoverScope(request, scope), Assignment: assignment, Grant: grant,
	}, nil
}

// OpenManagedPostgresRollbackShutdownTakeoverDelivery borrows the assignment.
// The existing fence grant is replay-only. Shutdown needs a separate fresh
// acknowledgment.
func OpenManagedPostgresRollbackShutdownTakeoverDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverDelivery,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, ManagedPostgresRollbackFenceAdmission, ManagedPostgresRollbackShutdownTakeoverScope, error) {
	var zeroAssignment ManagedPostgresRollbackAssignment
	var zeroAdmission ManagedPostgresRollbackFenceAdmission
	var zeroScope ManagedPostgresRollbackShutdownTakeoverScope
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroScope, invalidBackingChangeDelivery()
	}
	attempt, scope, err := openManagedPostgresRollbackShutdownTakeoverScope(wire.GetScope(), authenticated)
	if err != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroScope, err
	}
	assigned, snapshot, err := OpenManagedPostgresRollbackAssignment(wire.GetAssignment(), attempt.Executor)
	if err != nil || assigned.StartedAt == nil || !workexecution.SameAssignment(attempt, assigned) ||
		!attempt.StartedAt.Equal(*assigned.StartedAt) {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroScope, invalidBackingChangeDelivery()
	}
	progress, err := snapshot.Progress.Begin(snapshot.Plan)
	if err != nil || progress.Pending == nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroScope, invalidBackingChangeDelivery()
	}
	admission, err := OpenManagedPostgresRollbackFenceGrant(
		wire.GetGrant(),
		wire.GetScope().GetOriginal(),
		*progress.Pending,
	)
	if err != nil || ValidateManagedPostgresRollbackShutdownTakeover(attempt, snapshot, admission, scope) != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroScope, invalidBackingChangeDelivery()
	}
	return attempt, snapshot, admission, scope, nil
}

func ClearManagedPostgresRollbackShutdownTakeoverDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverDelivery,
) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.ManagedPostgresRollback)
		wire.Assignment = nil
	}
}

func EncodeManagedPostgresRollbackShutdownTakeoverRequest(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackFenceAdmission,
	scope ManagedPostgresRollbackShutdownTakeoverScope,
) (*agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverRequest, error) {
	if err := ValidateManagedPostgresRollbackShutdownTakeover(attempt, snapshot, admission, scope); err != nil {
		return nil, err
	}
	request, err := EncodeManagedPostgresRollbackFenceGrantRequest(attempt, scope.PreflightRevision)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverRequest{
		Scope: encodeManagedPostgresRollbackShutdownTakeoverScope(request, scope),
	}, nil
}

// OpenManagedPostgresRollbackShutdownTakeoverRequest checks the authenticated
// wire shape. The caller must reopen the committed checkpoint, exact lease
// and absent dispatch before issuing an authorization.
func OpenManagedPostgresRollbackShutdownTakeoverRequest(
	wire *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackShutdownTakeoverScope, error) {
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, ManagedPostgresRollbackShutdownTakeoverScope{}, invalidBackingChangeDelivery()
	}
	return openManagedPostgresRollbackShutdownTakeoverScope(wire.GetScope(), authenticated)
}

func EncodeManagedPostgresRollbackShutdownTakeoverAck(
	request *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverRequest,
	shutdownRevision int64,
	fresh bool,
	delivery ...*agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryDelivery,
) (*agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverAck, error) {
	if len(delivery) > 1 {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverAck{
		Accepted:         proto.CloneOf(request),
		ShutdownRevision: shutdownRevision,
		Fresh:            fresh,
	}
	if len(delivery) == 1 {
		wire.FencedRecovery = proto.CloneOf(delivery[0])
	}
	if _, _, err := OpenManagedPostgresRollbackShutdownTakeoverAck(wire, request); err != nil {
		ClearManagedPostgresRollbackShutdownTakeoverAck(wire)
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackShutdownTakeoverAck(
	wire *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverAck,
	expected *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverRequest,
) (int64, bool, error) {
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expected) {
		return 0, false, invalidBackingChangeDelivery()
	}
	actor := managedRollbackShutdownTakeoverActor(expected.GetScope())
	_, scope, err := OpenManagedPostgresRollbackShutdownTakeoverRequest(expected, actor)
	if err != nil || wire.GetShutdownRevision() <= scope.Recovery.Revision {
		return 0, false, invalidBackingChangeDelivery()
	}
	if next := wire.GetFencedRecovery(); next != nil {
		nextScope := next.GetScope()
		_, _, _, recovered, err := OpenManagedPostgresRollbackFencedRecoveryDelivery(next, actor)
		if err != nil || !proto.Equal(nextScope.GetOriginal(), expected.GetScope().GetOriginal()) ||
			recovered.ShutdownRevision != wire.GetShutdownRevision() || recovered.Takeover != scope {
			return 0, false, invalidBackingChangeDelivery()
		}
	}
	return wire.GetShutdownRevision(), wire.GetFresh(), nil
}

func ClearManagedPostgresRollbackShutdownTakeoverAck(
	wire *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverAck,
) {
	if next := wire.GetFencedRecovery(); next != nil {
		ClearManagedPostgresRollbackFencedRecoveryDelivery(next)
		wire.FencedRecovery = nil
	}
}

// ValidateManagedPostgresRollbackShutdownTakeover checks the exact replayed
// fence and consumed disable action. The caller must enforce absence of a
// previously admitted shutdown before returning fresh dispatch.
func ValidateManagedPostgresRollbackShutdownTakeover(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackFenceAdmission,
	scope ManagedPostgresRollbackShutdownTakeoverScope,
) error {
	if !scope.valid(attempt, scope.Recovery.Actor) || scope.DisabledAdmittedAt.Before(admission.AdmittedAt) ||
		!validManagedPostgresRollbackFenceReplayAtCP0(
			attempt,
			snapshot,
			admission,
			scope.PreflightRevision,
			scope.GrantRevision,
		) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func (scope ManagedPostgresRollbackShutdownTakeoverScope) valid(
	attempt workexecution.Attempt,
	identity workexecution.Identity,
) bool {
	return scope.PreflightRevision > 0 && scope.GrantRevision > scope.PreflightRevision &&
		scope.DisabledRevision > scope.GrantRevision &&
		scope.Recovery.valid(attempt, identity, scope.DisabledRevision) &&
		canonicalManagedPostgresRollbackInstant(scope.DisabledAdmittedAt) &&
		!scope.DisabledAdmittedAt.Before(*attempt.StartedAt) &&
		scope.DisabledAdmittedAt.Before(attempt.Deadline) &&
		!scope.Recovery.AdmittedAt.Before(scope.DisabledAdmittedAt)
}

func encodeManagedPostgresRollbackShutdownTakeoverScope(
	original *agentpb.BackingChangeManagedPostgresRollbackFenceGrantRequest,
	scope ManagedPostgresRollbackShutdownTakeoverScope,
) *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverScope {
	recovery := scope.Recovery
	return &agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverScope{Original: original,
		ActorHostId: recovery.Actor.HostID, ActorAgentId: recovery.Actor.AgentID, ActorGeneration: recovery.Actor.Generation,
		RecoveryRevision: recovery.Revision, AdmittedAtUnixNano: recovery.AdmittedAt.UnixNano(), ExpiresAtUnixNano: recovery.ExpiresAt.UnixNano(),
		GrantRevision: scope.GrantRevision, DisabledRevision: scope.DisabledRevision, DisabledAdmittedAtUnixNano: scope.DisabledAdmittedAt.UnixNano()}
}

func openManagedPostgresRollbackShutdownTakeoverScope(
	wire *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverScope,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackShutdownTakeoverScope, error) {
	request := wire.GetOriginal()
	attempt, preflight, err := OpenManagedPostgresRollbackFenceGrantRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	scope := ManagedPostgresRollbackShutdownTakeoverScope{
		PreflightRevision:  preflight,
		GrantRevision:      wire.GetGrantRevision(),
		DisabledRevision:   wire.GetDisabledRevision(),
		DisabledAdmittedAt: time.Unix(0, wire.GetDisabledAdmittedAtUnixNano()).UTC(),
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:    managedRollbackShutdownTakeoverActor(wire),
			Revision: wire.GetRecoveryRevision(),
			AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
				UTC(),
			ExpiresAt: time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
		},
	}
	if err != nil || !scope.valid(attempt, authenticated) {
		return workexecution.Attempt{}, ManagedPostgresRollbackShutdownTakeoverScope{}, invalidBackingChangeDelivery()
	}
	return attempt, scope, nil
}

func managedRollbackShutdownTakeoverActor(
	wire *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverScope,
) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetActorHostId(),
		AgentID:    wire.GetActorAgentId(),
		Generation: wire.GetActorGeneration(),
	}
}
