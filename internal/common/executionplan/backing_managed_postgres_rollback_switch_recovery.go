package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const ManagedPostgresRollbackSwitchRecoveryExchangeKind = "backing_change_managed_postgres_rollback_switch_recovery"

// ValidManagedPostgresRollbackSwitchRecordTime preserves the old deadline for
// ordinary reports and accepts a separately bounded replacement observation.
func ValidManagedPostgresRollbackSwitchRecordTime(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackSwitchObservation,
	recordedAt time.Time,
) bool {
	if !canonicalManagedPostgresRollbackInstant(recordedAt) ||
		!validManagedPostgresRollbackSwitchShape(attempt, observation) ||
		recordedAt.Before(observation.ObservedAt) {
		return false
	}
	if observation.Recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return recordedAt.Before(attempt.Deadline)
	}
	return !recordedAt.After(observation.Recovery.ExpiresAt)
}

// ValidateManagedPostgresRollbackSwitchRecoveryObservation accepts only a
// converged reverse route after the exact consumed dispatch. The caller must
// independently compare the authenticated actor and durable dispatch lease.
func ValidateManagedPostgresRollbackSwitchRecoveryObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackSwitchAdmission,
	observation ManagedPostgresRollbackSwitchObservation,
) error {
	if !validManagedPostgresRollbackSwitchRecoveryAdmission(attempt, snapshot, admission, observation.Recovery) {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackSwitchObservation(attempt, snapshot, admission, observation)
}

func validManagedPostgresRollbackSwitchRecoveryAdmission(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackSwitchAdmission,
	recovery ManagedPostgresRollbackServingRecovery,
) bool {
	return snapshot.Started != nil && snapshot.CheckpointRevision == snapshot.StartedRevision &&
		snapshot.Switched == nil &&
		admission.Replay &&
		admission.DispatchRevision > admission.Revision &&
		recovery.valid(attempt, recovery.Actor, admission.DispatchRevision) &&
		!recovery.AdmittedAt.Before(admission.AdmittedAt) &&
		(admission.Takeover == nil || !recovery.AdmittedAt.Before(admission.Takeover.Recovery.AdmittedAt)) &&
		validManagedPostgresRollbackSwitchAdmission(attempt, snapshot, admission)
}

func EncodeManagedPostgresRollbackSwitchRecoveryDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackSwitchAdmission,
	recovery ManagedPostgresRollbackServingRecovery,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryDelivery, error) {
	if !validManagedPostgresRollbackSwitchRecoveryAdmission(attempt, snapshot, admission, recovery) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRollbackSwitchRequest(attempt, snapshot.StartedRevision, snapshot.StartedProof)
	if err != nil {
		return nil, err
	}
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		return nil, err
	}
	grant, err := encodeManagedPostgresRollbackSwitchGrant(request, snapshot, admission)
	if err != nil {
		clear(assignment.ManagedPostgresRollback)
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryDelivery{
		Scope: encodeManagedPostgresRollbackSwitchRecoveryScope(
			request,
			recovery,
			admission.Revision,
			admission.DispatchRevision,
		),
		Assignment: assignment, Grant: grant,
	}, nil
}

// OpenManagedPostgresRollbackSwitchRecoveryDelivery returns the original
// running attempt identity without rebinding it to the replacement.
// The artifact is borrowed until the delivery is cleared.
func OpenManagedPostgresRollbackSwitchRecoveryDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryDelivery,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, ManagedPostgresRollbackSwitchAdmission, ManagedPostgresRollbackServingRecovery, error) {
	var zeroAssignment ManagedPostgresRollbackAssignment
	var zeroAdmission ManagedPostgresRollbackSwitchAdmission
	var zeroRecovery ManagedPostgresRollbackServingRecovery
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, invalidBackingChangeDelivery()
	}
	scope := wire.GetScope()
	attempt, recovery, started, proof, err := openManagedPostgresRollbackSwitchRecoveryScope(scope, authenticated)
	if err != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, err
	}
	assigned, snapshot, err := OpenManagedPostgresRollbackAssignment(wire.GetAssignment(), attempt.Executor)
	if err != nil || assigned.StartedAt == nil || !workexecution.SameAssignment(attempt, assigned) ||
		!attempt.StartedAt.Equal(*assigned.StartedAt) ||
		snapshot.StartedRevision != started ||
		snapshot.StartedProof != proof {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, invalidBackingChangeDelivery()
	}
	admission, err := openManagedPostgresRollbackSwitchGrant(wire.GetGrant(), scope.GetOriginal(), snapshot)
	if err != nil || admission.Revision != scope.GetGrantRevision() ||
		admission.DispatchRevision != scope.GetDispatchRevision() ||
		!validManagedPostgresRollbackSwitchRecoveryAdmission(attempt, snapshot, admission, recovery) {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, invalidBackingChangeDelivery()
	}
	return attempt, snapshot, admission, recovery, nil
}

func ClearManagedPostgresRollbackSwitchRecoveryDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryDelivery,
) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.ManagedPostgresRollback)
		wire.Assignment = nil
	}
	if grant := wire.GetGrant(); grant != nil {
		ClearManagedPostgresRollbackSwitchGrant(grant)
		wire.Grant = nil
	}
}

func EncodeManagedPostgresRollbackSwitchRecoveryReport(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackSwitchObservation,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryReport, error) {
	if observed.Recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRollbackSwitchRequest(attempt, observed.StartedRevision, observed.StartedProof)
	if err != nil {
		return nil, err
	}
	readback, err := encodeManagedPostgresRollbackSwitchReport(attempt, observed)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryReport{
		Scope: encodeManagedPostgresRollbackSwitchRecoveryScope(
			request,
			observed.Recovery,
			observed.GrantRevision,
			observed.DispatchRevision,
		),
		Readback: readback,
	}, nil
}

func OpenManagedPostgresRollbackSwitchRecoveryReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryReport,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackSwitchObservation, error) {
	var zero ManagedPostgresRollbackSwitchObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	scope := wire.GetScope()
	attempt, recovery, started, proof, err := openManagedPostgresRollbackSwitchRecoveryScope(scope, authenticated)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	fromReport, observed, err := openManagedPostgresRollbackSwitchReport(wire.GetReadback(), attempt.Executor, recovery)
	if err != nil || !workexecution.SameAssignment(attempt, fromReport) ||
		!attempt.StartedAt.Equal(*fromReport.StartedAt) ||
		observed.StartedRevision != started ||
		observed.StartedProof != proof ||
		observed.GrantRevision != scope.GetGrantRevision() ||
		observed.DispatchRevision != scope.GetDispatchRevision() {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, observed, nil
}

func EncodeManagedPostgresRollbackSwitchRecoveryAck(
	report *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryReport,
	revision int64,
	proof workexecution.Input,
	next ...*agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverDelivery,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryAck, error) {
	if len(next) > 1 {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryAck{Accepted: proto.CloneOf(report),
		ReceiptRevision: revision, Proof: managedEndpointWireReference(proof)}
	if len(next) == 1 {
		wire.PolicyTakeover = proto.CloneOf(next[0])
	}
	if _, err := OpenManagedPostgresRollbackSwitchRecoveryAck(wire, report); err != nil {
		ClearManagedPostgresRollbackSwitchRecoveryAck(wire)
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackSwitchRecoveryAck(wire *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryReport,
) (ManagedPostgresRollbackSwitchReceipt, error) {
	var zero ManagedPostgresRollbackSwitchReceipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, observed, err := OpenManagedPostgresRollbackSwitchRecoveryReport(
		expectedReport,
		managedRollbackSwitchRecoveryActor(expectedReport.GetScope()),
	)
	proof := managedEndpointInput(wire.GetProof())
	if err != nil || wire.GetReceiptRevision() <= observed.Recovery.Revision ||
		!validManagedEndpointReference(attempt, proof) || proof == observed.StartedProof {
		return zero, invalidBackingChangeDelivery()
	}
	if next := wire.GetPolicyTakeover(); next != nil {
		bound, snapshot, scope, _, err := OpenManagedPostgresRollbackPolicyTakeoverDelivery(
			next,
			observed.Recovery.Actor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, bound) || !attempt.StartedAt.Equal(*bound.StartedAt) ||
			snapshot.SwitchRevision != wire.GetReceiptRevision() || snapshot.SwitchProof != proof ||
			snapshot.Switched == nil || *snapshot.Switched != observed ||
			scope.AnchorRevision < wire.GetReceiptRevision() || scope.Recovery.AdmittedAt.Before(observed.ObservedAt) {
			return zero, invalidBackingChangeDelivery()
		}
	}
	return ManagedPostgresRollbackSwitchReceipt{Revision: wire.GetReceiptRevision(), Proof: proof}, nil
}

func ClearManagedPostgresRollbackSwitchRecoveryAck(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryAck,
) {
	if next := wire.GetPolicyTakeover(); next != nil {
		ClearManagedPostgresRollbackPolicyTakeoverDelivery(next)
		wire.PolicyTakeover = nil
	}
}

func encodeManagedPostgresRollbackSwitchRecoveryScope(
	original *agentpb.BackingChangeManagedPostgresRollbackSwitchRequest,
	recovery ManagedPostgresRollbackServingRecovery,
	grant, dispatch int64,
) *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryScope {
	return &agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryScope{Original: original,
		ActorHostId: recovery.Actor.HostID, ActorAgentId: recovery.Actor.AgentID, ActorGeneration: recovery.Actor.Generation,
		RecoveryRevision: recovery.Revision, AdmittedAtUnixNano: recovery.AdmittedAt.UnixNano(), ExpiresAtUnixNano: recovery.ExpiresAt.UnixNano(),
		GrantRevision: grant, DispatchRevision: dispatch}
}

func openManagedPostgresRollbackSwitchRecoveryScope(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryScope,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackServingRecovery, int64, workexecution.Input, error) {
	var zero ManagedPostgresRollbackServingRecovery
	request := wire.GetOriginal()
	attempt, started, proof, err := OpenManagedPostgresRollbackSwitchRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	recovery := ManagedPostgresRollbackServingRecovery{
		Actor:    managedRollbackSwitchRecoveryActor(wire),
		Revision: wire.GetRecoveryRevision(),
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
			UTC(),
		ExpiresAt: time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
	}
	if err != nil || wire.GetGrantRevision() <= started || wire.GetDispatchRevision() <= wire.GetGrantRevision() ||
		!recovery.valid(attempt, authenticated, wire.GetDispatchRevision()) {
		return workexecution.Attempt{}, zero, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, recovery, started, proof, nil
}

func managedRollbackSwitchRecoveryActor(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryScope,
) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetActorHostId(),
		AgentID:    wire.GetActorAgentId(),
		Generation: wire.GetActorGeneration(),
	}
}
