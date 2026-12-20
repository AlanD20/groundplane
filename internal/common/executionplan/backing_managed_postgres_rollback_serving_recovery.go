package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const ManagedPostgresRollbackServingRecoveryExchangeKind = "backing_change_managed_postgres_rollback_serving_recovery"

// ManagedPostgresRollbackServingRecovery authorizes readback of policy and
// serving after the original dispatch was durably consumed.
type ManagedPostgresRollbackServingRecovery struct {
	Actor      workexecution.Identity `json:"actor"`
	Revision   int64                  `json:"revision"`
	AdmittedAt time.Time              `json:"admitted_at"`
	ExpiresAt  time.Time              `json:"expires_at"`
}

func (recovery ManagedPostgresRollbackServingRecovery) valid(
	old workexecution.Attempt,
	authenticated workexecution.Identity,
	dispatch int64,
) bool {
	actor := recovery.Actor
	return validRunningManagedPostgresRollbackAttempt(old) &&
		actor == authenticated && actor.Validate() == nil && actor.Executor == workexecution.Agent &&
		actor.HostID == old.Executor.HostID && actor.Generation > old.Executor.Generation &&
		recovery.Revision > dispatch && canonicalManagedPostgresRollbackInstant(recovery.AdmittedAt) &&
		canonicalManagedPostgresRollbackInstant(recovery.ExpiresAt) &&
		!recovery.AdmittedAt.Before(*old.StartedAt) && recovery.ExpiresAt.After(recovery.AdmittedAt)
}

// ValidManagedPostgresRollbackServingRecordTime preserves the old deadline for
// ordinary claims and requires a separately bounded recovery observation for
// a replacement. Store callers also compare the exact durable recovery lease.
func ValidManagedPostgresRollbackServingRecordTime(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackServingObservation,
	recordedAt time.Time,
) bool {
	if !canonicalManagedPostgresRollbackInstant(recordedAt) ||
		!validManagedPostgresRollbackServingShape(attempt, observation) ||
		recordedAt.Before(observation.Readback.ObservedAt) {
		return false
	}
	if observation.Recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return recordedAt.Before(attempt.Deadline)
	}
	return !recordedAt.After(observation.Recovery.ExpiresAt)
}

// ValidateManagedPostgresRollbackServingRecoveryObservation restricts the
// replacement to the exact process covered by the immutable dispatch proof.
func ValidateManagedPostgresRollbackServingRecoveryObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackServingAdmission,
	observation ManagedPostgresRollbackServingObservation,
) error {
	if !validManagedPostgresRollbackServingRecoveryAdmission(attempt, snapshot, admission, observation.Recovery) {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackServingObservation(
		attempt,
		snapshot,
		admission,
		*admission.Before,
		observation,
	)
}

func validManagedPostgresRollbackServingRecoveryAdmission(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackServingAdmission,
	recovery ManagedPostgresRollbackServingRecovery,
) bool {
	return snapshot.Switched != nil && snapshot.CheckpointRevision == snapshot.SwitchRevision &&
		snapshot.Serving == nil &&
		admission.Replay &&
		admission.DispatchRevision > admission.Revision &&
		admission.Before != nil &&
		recovery.valid(attempt, recovery.Actor, admission.DispatchRevision) &&
		!recovery.AdmittedAt.Before(admission.Before.ObservedAt) &&
		ValidateManagedPostgresRollbackServingBefore(attempt, snapshot, admission, *admission.Before) == nil
}

func EncodeManagedPostgresRollbackServingRecoveryDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackServingAdmission,
	recovery ManagedPostgresRollbackServingRecovery,
) (*agentpb.BackingChangeManagedPostgresRollbackServingRecoveryDelivery, error) {
	if !validManagedPostgresRollbackServingRecoveryAdmission(attempt, snapshot, admission, recovery) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRollbackServingRequest(attempt, snapshot.SwitchRevision, snapshot.SwitchProof)
	if err != nil {
		return nil, err
	}
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		return nil, err
	}
	grant, err := encodeManagedPostgresRollbackServingGrant(request, snapshot, admission)
	if err != nil {
		clear(assignment.ManagedPostgresRollback)
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackServingRecoveryDelivery{
		Scope: encodeManagedPostgresRollbackServingRecoveryScope(
			request,
			recovery,
			admission.Revision,
			admission.DispatchRevision,
		),
		Assignment: assignment, Grant: grant,
	}, nil
}

// OpenManagedPostgresRollbackServingRecoveryDelivery returns the original
// running attempt identity without rebinding it to the replacement.
// The artifact is borrowed until the delivery is cleared.
func OpenManagedPostgresRollbackServingRecoveryDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryDelivery,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, ManagedPostgresRollbackServingAdmission, ManagedPostgresRollbackServingRecovery, error) {
	var zeroAssignment ManagedPostgresRollbackAssignment
	var zeroAdmission ManagedPostgresRollbackServingAdmission
	var zeroRecovery ManagedPostgresRollbackServingRecovery
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, invalidBackingChangeDelivery()
	}
	scope := wire.GetScope()
	attempt, recovery, switched, proof, err := openManagedPostgresRollbackServingRecoveryScope(scope, authenticated)
	if err != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, err
	}
	assigned, snapshot, err := OpenManagedPostgresRollbackAssignment(wire.GetAssignment(), attempt.Executor)
	if err != nil || assigned.StartedAt == nil || !workexecution.SameAssignment(attempt, assigned) ||
		!attempt.StartedAt.Equal(*assigned.StartedAt) ||
		snapshot.SwitchRevision != switched ||
		snapshot.SwitchProof != proof {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, invalidBackingChangeDelivery()
	}
	admission, err := openManagedPostgresRollbackServingGrant(wire.GetGrant(), scope.GetOriginal(), snapshot)
	if err != nil || admission.Revision != scope.GetGrantRevision() ||
		admission.DispatchRevision != scope.GetDispatchRevision() ||
		!validManagedPostgresRollbackServingRecoveryAdmission(attempt, snapshot, admission, recovery) {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, invalidBackingChangeDelivery()
	}
	return attempt, snapshot, admission, recovery, nil
}

func ClearManagedPostgresRollbackServingRecoveryDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryDelivery,
) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.ManagedPostgresRollback)
		wire.Assignment = nil
	}
	if grant := wire.GetGrant(); grant != nil {
		ClearManagedPostgresRollbackServingGrant(grant)
		wire.Grant = nil
	}
}

func EncodeManagedPostgresRollbackServingRecoveryReport(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackServingObservation,
) (*agentpb.BackingChangeManagedPostgresRollbackServingRecoveryReport, error) {
	if observed.Recovery == (ManagedPostgresRollbackServingRecovery{}) ||
		!validManagedPostgresRollbackServingShape(attempt, observed) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRollbackServingRequest(attempt, observed.SwitchRevision, observed.SwitchProof)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackServingRecoveryReport{
		Scope: encodeManagedPostgresRollbackServingRecoveryScope(
			request,
			observed.Recovery,
			observed.GrantRevision,
			observed.DispatchRevision,
		),
		Readback: encodeManagedPostgresRollbackServingReadback(observed.Readback),
	}, nil
}

func OpenManagedPostgresRollbackServingRecoveryReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryReport,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackServingObservation, error) {
	var zero ManagedPostgresRollbackServingObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	scope := wire.GetScope()
	attempt, recovery, switched, proof, err := openManagedPostgresRollbackServingRecoveryScope(scope, authenticated)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	readback, err := openManagedPostgresRollbackServingReadback(wire.GetReadback())
	observed := ManagedPostgresRollbackServingObservation{
		Recovery:         recovery,
		SwitchRevision:   switched,
		SwitchProof:      proof,
		GrantRevision:    scope.GetGrantRevision(),
		DispatchRevision: scope.GetDispatchRevision(),
		Readback:         readback,
	}
	if err != nil || !validManagedPostgresRollbackServingShape(attempt, observed) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, observed, nil
}

func EncodeManagedPostgresRollbackServingRecoveryAck(
	report *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryReport,
	revision int64,
	proof workexecution.Input,
) (*agentpb.BackingChangeManagedPostgresRollbackServingRecoveryAck, error) {
	wire := &agentpb.BackingChangeManagedPostgresRollbackServingRecoveryAck{Accepted: proto.CloneOf(report),
		ReceiptRevision: revision, Proof: managedEndpointWireReference(proof)}
	if _, err := OpenManagedPostgresRollbackServingRecoveryAck(wire, report); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackServingRecoveryAck(wire *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryReport,
) (ManagedPostgresRollbackServingReceipt, error) {
	var zero ManagedPostgresRollbackServingReceipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, observed, err := OpenManagedPostgresRollbackServingRecoveryReport(
		expectedReport,
		managedRollbackServingRecoveryActor(expectedReport.GetScope()),
	)
	proof := managedEndpointInput(wire.GetProof())
	if err != nil || wire.GetReceiptRevision() <= observed.Recovery.Revision ||
		!validManagedEndpointReference(attempt, proof) || proof == observed.SwitchProof {
		return zero, invalidBackingChangeDelivery()
	}
	return ManagedPostgresRollbackServingReceipt{Revision: wire.GetReceiptRevision(), Proof: proof}, nil
}

func encodeManagedPostgresRollbackServingRecoveryScope(
	original *agentpb.BackingChangeManagedPostgresRollbackServingRequest,
	recovery ManagedPostgresRollbackServingRecovery,
	grant, dispatch int64,
) *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryScope {
	return &agentpb.BackingChangeManagedPostgresRollbackServingRecoveryScope{Original: original,
		ActorHostId: recovery.Actor.HostID, ActorAgentId: recovery.Actor.AgentID, ActorGeneration: recovery.Actor.Generation,
		RecoveryRevision: recovery.Revision, AdmittedAtUnixNano: recovery.AdmittedAt.UnixNano(), ExpiresAtUnixNano: recovery.ExpiresAt.UnixNano(),
		GrantRevision: grant, DispatchRevision: dispatch}
}

func openManagedPostgresRollbackServingRecoveryScope(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryScope,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackServingRecovery, int64, workexecution.Input, error) {
	var zero ManagedPostgresRollbackServingRecovery
	request := wire.GetOriginal()
	attempt, switched, proof, err := OpenManagedPostgresRollbackServingRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	recovery := ManagedPostgresRollbackServingRecovery{
		Actor:    managedRollbackServingRecoveryActor(wire),
		Revision: wire.GetRecoveryRevision(),
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
			UTC(),
		ExpiresAt: time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
	}
	if err != nil || wire.GetGrantRevision() <= switched || wire.GetDispatchRevision() <= wire.GetGrantRevision() ||
		!recovery.valid(attempt, authenticated, wire.GetDispatchRevision()) {
		return workexecution.Attempt{}, zero, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, recovery, switched, proof, nil
}

func managedRollbackServingRecoveryActor(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryScope,
) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetActorHostId(),
		AgentID:    wire.GetActorAgentId(),
		Generation: wire.GetActorGeneration(),
	}
}
