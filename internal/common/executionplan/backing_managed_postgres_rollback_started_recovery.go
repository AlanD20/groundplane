package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const ManagedPostgresRollbackStartedRecoveryExchangeKind = "backing_change_managed_postgres_rollback_started_recovery"

// ValidManagedPostgresRollbackStartedRecordTime preserves the old deadline for
// ordinary reports and accepts a separately bounded replacement observation.
func ValidManagedPostgresRollbackStartedRecordTime(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackStartedObservation,
	recordedAt time.Time,
) bool {
	if !canonicalManagedPostgresRollbackInstant(recordedAt) ||
		!validManagedPostgresRollbackStartedShape(attempt, observation) ||
		recordedAt.Before(observation.ObservedAt) {
		return false
	}
	if observation.Recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return recordedAt.Before(attempt.Deadline)
	}
	return !recordedAt.After(observation.Recovery.ExpiresAt)
}

// ValidateManagedPostgresRollbackStartedRecoveryObservation accepts only the
// exact original process started under a consumed EnableOriginal grant. The
// caller must independently compare the authenticated actor and durable lease.
func ValidateManagedPostgresRollbackStartedRecoveryObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackEnableAdmission,
	observation ManagedPostgresRollbackStartedObservation,
) error {
	if !validManagedPostgresRollbackStartedRecoveryAdmission(attempt, snapshot, admission, observation.Recovery) {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackStartedObservation(attempt, snapshot, admission, observation)
}

func validManagedPostgresRollbackStartedRecoveryAdmission(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackEnableAdmission,
	recovery ManagedPostgresRollbackServingRecovery,
) bool {
	return snapshot.OriginalVerified != nil && snapshot.CheckpointRevision == snapshot.OriginalVerificationRevision &&
		snapshot.Started == nil && admission.Replay && recovery.valid(attempt, recovery.Actor, admission.Revision) &&
		(admission.Takeover == nil || validManagedPostgresRollbackStartTakeoverReader(recovery, *admission.Takeover)) &&
		!recovery.AdmittedAt.Before(
			admission.AdmittedAt,
		) && validManagedPostgresRollbackEnableAdmission(attempt, snapshot, admission)
}

func EncodeManagedPostgresRollbackStartedRecoveryDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackEnableAdmission,
	recovery ManagedPostgresRollbackServingRecovery,
) (*agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryDelivery, error) {
	if !validManagedPostgresRollbackStartedRecoveryAdmission(attempt, snapshot, admission, recovery) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRollbackEnableRequest(
		attempt,
		snapshot.OriginalVerificationRevision,
		snapshot.OriginalVerificationProof,
	)
	if err != nil {
		return nil, err
	}
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		return nil, err
	}
	grant, err := encodeManagedPostgresRollbackEnableGrant(request, snapshot, admission)
	if err != nil {
		clear(assignment.ManagedPostgresRollback)
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryDelivery{
		Scope:      encodeManagedPostgresRollbackStartedRecoveryScope(request, recovery, admission.Revision),
		Assignment: assignment, Grant: grant,
	}, nil
}

// OpenManagedPostgresRollbackStartedRecoveryDelivery returns the original
// running attempt identity without rebinding it to the replacement.
// The artifact is borrowed until the delivery is cleared.
func OpenManagedPostgresRollbackStartedRecoveryDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryDelivery,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, ManagedPostgresRollbackEnableAdmission, ManagedPostgresRollbackServingRecovery, error) {
	var zeroAssignment ManagedPostgresRollbackAssignment
	var zeroAdmission ManagedPostgresRollbackEnableAdmission
	var zeroRecovery ManagedPostgresRollbackServingRecovery
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, invalidBackingChangeDelivery()
	}
	scope := wire.GetScope()
	attempt, recovery, verified, proof, err := openManagedPostgresRollbackStartedRecoveryScope(scope, authenticated)
	if err != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, err
	}
	assigned, snapshot, err := OpenManagedPostgresRollbackAssignment(wire.GetAssignment(), attempt.Executor)
	if err != nil || assigned.StartedAt == nil || !workexecution.SameAssignment(attempt, assigned) ||
		!attempt.StartedAt.Equal(*assigned.StartedAt) ||
		snapshot.OriginalVerificationRevision != verified ||
		snapshot.OriginalVerificationProof != proof {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, invalidBackingChangeDelivery()
	}
	admission, err := openManagedPostgresRollbackEnableGrant(wire.GetGrant(), scope.GetOriginal(), snapshot)
	if err != nil || admission.Revision != scope.GetGrantRevision() ||
		!validManagedPostgresRollbackStartedRecoveryAdmission(attempt, snapshot, admission, recovery) {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroRecovery, invalidBackingChangeDelivery()
	}
	return attempt, snapshot, admission, recovery, nil
}

func ClearManagedPostgresRollbackStartedRecoveryDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryDelivery,
) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.ManagedPostgresRollback)
		wire.Assignment = nil
	}
	if grant := wire.GetGrant(); grant != nil {
		ClearManagedPostgresRollbackEnableGrant(grant)
		wire.Grant = nil
	}
}

func EncodeManagedPostgresRollbackStartedRecoveryReport(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackStartedObservation,
) (*agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryReport, error) {
	if observed.Recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRollbackEnableRequest(
		attempt,
		observed.VerificationRevision,
		observed.VerificationProof,
	)
	if err != nil {
		return nil, err
	}
	readback, err := encodeManagedPostgresRollbackStartedReport(attempt, observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryReport{
		Scope:    encodeManagedPostgresRollbackStartedRecoveryScope(request, observed.Recovery, observed.GrantRevision),
		Readback: readback,
	}
	if observed.Takeover != (ManagedPostgresRollbackStartTakeoverScope{}) {
		wire.Takeover = encodeManagedPostgresRollbackStartTakeoverScope(proto.CloneOf(request), observed.Takeover)
		wire.GrantAdmittedAtUnixNano = observed.GrantAdmittedAt.UnixNano()
	}
	return wire, nil
}

func OpenManagedPostgresRollbackStartedRecoveryReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryReport,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackStartedObservation, error) {
	var zero ManagedPostgresRollbackStartedObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	scope := wire.GetScope()
	attempt, recovery, verified, proof, err := openManagedPostgresRollbackStartedRecoveryScope(scope, authenticated)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	var historical ManagedPostgresRollbackStartTakeoverScope
	var grantedAt time.Time
	if takeover := wire.GetTakeover(); takeover != nil {
		_, parsed, _, _, err := openManagedPostgresRollbackStartTakeoverScope(
			takeover,
			managedRollbackStartTakeoverActor(takeover),
		)
		if err != nil || !proto.Equal(takeover.GetOriginal(), scope.GetOriginal()) {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		historical = parsed
		grantedAt = time.Unix(0, wire.GetGrantAdmittedAtUnixNano()).UTC()
	} else if wire.GetGrantAdmittedAtUnixNano() != 0 {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	fromReport, observed, err := openManagedPostgresRollbackStartedReport(
		wire.GetReadback(),
		attempt.Executor,
		recovery,
		historical,
		grantedAt,
	)
	if err != nil || !workexecution.SameAssignment(attempt, fromReport) ||
		!attempt.StartedAt.Equal(*fromReport.StartedAt) ||
		observed.VerificationRevision != verified ||
		observed.VerificationProof != proof ||
		observed.GrantRevision != scope.GetGrantRevision() {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, observed, nil
}

func EncodeManagedPostgresRollbackStartedRecoveryAck(
	report *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryReport,
	revision int64,
	proof workexecution.Input,
	next ...*agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverDelivery,
) (*agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryAck, error) {
	if len(next) > 1 {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryAck{Accepted: proto.CloneOf(report),
		ReceiptRevision: revision, Proof: managedEndpointWireReference(proof)}
	if len(next) == 1 {
		wire.SwitchTakeover = proto.CloneOf(next[0])
	}
	if _, err := OpenManagedPostgresRollbackStartedRecoveryAck(wire, report); err != nil {
		ClearManagedPostgresRollbackStartedRecoveryAck(wire)
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackStartedRecoveryAck(wire *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryReport,
) (ManagedPostgresRollbackStartedReceipt, error) {
	var zero ManagedPostgresRollbackStartedReceipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, observed, err := OpenManagedPostgresRollbackStartedRecoveryReport(
		expectedReport,
		managedRollbackStartedRecoveryActor(expectedReport.GetScope()),
	)
	proof := managedEndpointInput(wire.GetProof())
	if err != nil || wire.GetReceiptRevision() <= observed.Recovery.Revision ||
		!validManagedEndpointReference(attempt, proof) || proof == observed.VerificationProof {
		return zero, invalidBackingChangeDelivery()
	}
	if next := wire.GetSwitchTakeover(); next != nil {
		bound, snapshot, scope, _, err := OpenManagedPostgresRollbackSwitchTakeoverDelivery(
			next,
			observed.Recovery.Actor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, bound) || !attempt.StartedAt.Equal(*bound.StartedAt) ||
			snapshot.StartedRevision != wire.GetReceiptRevision() || snapshot.StartedProof != proof ||
			snapshot.Started == nil || *snapshot.Started != observed ||
			scope.AnchorRevision < wire.GetReceiptRevision() || scope.Recovery.AdmittedAt.Before(observed.ObservedAt) {
			return zero, invalidBackingChangeDelivery()
		}
	}
	return ManagedPostgresRollbackStartedReceipt{Revision: wire.GetReceiptRevision(), Proof: proof}, nil
}

func ClearManagedPostgresRollbackStartedRecoveryAck(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryAck,
) {
	if next := wire.GetSwitchTakeover(); next != nil {
		ClearManagedPostgresRollbackSwitchTakeoverDelivery(next)
		wire.SwitchTakeover = nil
	}
}

func encodeManagedPostgresRollbackStartedRecoveryScope(
	original *agentpb.BackingChangeManagedPostgresRollbackEnableRequest,
	recovery ManagedPostgresRollbackServingRecovery,
	grant int64,
) *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryScope {
	return &agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryScope{Original: original,
		ActorHostId: recovery.Actor.HostID, ActorAgentId: recovery.Actor.AgentID, ActorGeneration: recovery.Actor.Generation,
		RecoveryRevision: recovery.Revision, AdmittedAtUnixNano: recovery.AdmittedAt.UnixNano(), ExpiresAtUnixNano: recovery.ExpiresAt.UnixNano(),
		GrantRevision: grant}
}

func openManagedPostgresRollbackStartedRecoveryScope(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryScope,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackServingRecovery, int64, workexecution.Input, error) {
	var zero ManagedPostgresRollbackServingRecovery
	request := wire.GetOriginal()
	attempt, verified, proof, err := OpenManagedPostgresRollbackEnableRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	recovery := ManagedPostgresRollbackServingRecovery{
		Actor:    managedRollbackStartedRecoveryActor(wire),
		Revision: wire.GetRecoveryRevision(),
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
			UTC(),
		ExpiresAt: time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
	}
	if err != nil || wire.GetGrantRevision() <= verified ||
		!recovery.valid(attempt, authenticated, wire.GetGrantRevision()) {
		return workexecution.Attempt{}, zero, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, recovery, verified, proof, nil
}

func managedRollbackStartedRecoveryActor(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryScope,
) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetActorHostId(),
		AgentID:    wire.GetActorAgentId(),
		Generation: wire.GetActorGeneration(),
	}
}
