package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const ManagedPostgresRollbackFencedRecoveryExchangeKind = "backing_change_managed_postgres_rollback_fenced_recovery"

// ValidManagedPostgresRollbackFencedRecordTime preserves the old deadline for
// ordinary reports and accepts a separately bounded replacement observation.
func ValidManagedPostgresRollbackFencedRecordTime(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackFencedObservation,
	recordedAt time.Time,
) bool {
	if !canonicalManagedPostgresRollbackInstant(recordedAt) ||
		!validManagedPostgresRollbackFencedShape(attempt, observation) ||
		recordedAt.Before(observation.ObservedAt) {
		return false
	}
	if observation.Recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return recordedAt.Before(attempt.Deadline)
	}
	return !recordedAt.After(observation.Recovery.ExpiresAt)
}

type ManagedPostgresRollbackFencedRecoveryScope struct {
	Recovery           ManagedPostgresRollbackServingRecovery
	PreflightRevision  int64
	GrantRevision      int64
	DisabledRevision   int64
	ShutdownRevision   int64
	ShutdownAdmittedAt time.Time
	Takeover           ManagedPostgresRollbackShutdownTakeoverScope
}

// ValidateManagedPostgresRollbackFencedRecoveryObservation binds the stopped
// pair to the exact ordered admissions. The store independently checks the
// authenticated actor, action records and durable recovery lease.
func ValidateManagedPostgresRollbackFencedRecoveryObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackFenceAdmission,
	observation ManagedPostgresRollbackFencedObservation,
) error {
	scope := managedPostgresRollbackFencedRecoveryObservationScope(observation)
	if !validManagedPostgresRollbackFencedRecoveryAdmission(attempt, snapshot, admission, scope) {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackFencedObservation(attempt, snapshot, admission, observation)
}

func (scope ManagedPostgresRollbackFencedRecoveryScope) valid(
	attempt workexecution.Attempt,
	actor workexecution.Identity,
) bool {
	if scope.PreflightRevision <= 0 || scope.GrantRevision <= scope.PreflightRevision ||
		scope.DisabledRevision <= scope.GrantRevision || scope.ShutdownRevision <= scope.DisabledRevision ||
		!scope.Recovery.valid(attempt, actor, scope.ShutdownRevision) ||
		!canonicalManagedPostgresRollbackInstant(
			scope.ShutdownAdmittedAt,
		) || scope.ShutdownAdmittedAt.Before(*attempt.StartedAt) ||
		scope.Recovery.AdmittedAt.Before(scope.ShutdownAdmittedAt) {
		return false
	}
	takeover := scope.Takeover
	if takeover == (ManagedPostgresRollbackShutdownTakeoverScope{}) {
		return scope.ShutdownAdmittedAt.Before(attempt.Deadline)
	}
	return takeover.valid(attempt, takeover.Recovery.Actor) && takeover.PreflightRevision == scope.PreflightRevision &&
		takeover.GrantRevision == scope.GrantRevision && takeover.DisabledRevision == scope.DisabledRevision &&
		scope.ShutdownRevision > takeover.Recovery.Revision && !scope.ShutdownAdmittedAt.Before(takeover.Recovery.AdmittedAt) &&
		scope.ShutdownAdmittedAt.Before(takeover.Recovery.ExpiresAt) &&
		(actor == takeover.Recovery.Actor || actor.Generation > takeover.Recovery.Actor.Generation)
}

func managedPostgresRollbackFencedRecoveryObservationScope(
	observation ManagedPostgresRollbackFencedObservation,
) ManagedPostgresRollbackFencedRecoveryScope {
	return ManagedPostgresRollbackFencedRecoveryScope{
		Recovery:           observation.Recovery,
		PreflightRevision:  observation.PreflightRevision,
		GrantRevision:      observation.GrantRevision,
		DisabledRevision:   observation.DisabledRevision,
		ShutdownRevision:   observation.ShutdownRevision,
		ShutdownAdmittedAt: observation.ShutdownAdmittedAt,
		Takeover:           observation.Takeover,
	}
}

func validManagedPostgresRollbackFencedRecoveryAdmission(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackFenceAdmission,
	scope ManagedPostgresRollbackFencedRecoveryScope,
) bool {
	if !scope.valid(attempt, scope.Recovery.Actor) || scope.ShutdownAdmittedAt.Before(admission.AdmittedAt) ||
		!validManagedPostgresRollbackFenceReplayAtCP0(
			attempt,
			snapshot,
			admission,
			scope.PreflightRevision,
			scope.GrantRevision,
		) {
		return false
	}
	return scope.Takeover == (ManagedPostgresRollbackShutdownTakeoverScope{}) ||
		!scope.Takeover.DisabledAdmittedAt.Before(admission.AdmittedAt)
}

func validManagedPostgresRollbackFenceReplayAtCP0(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackFenceAdmission,
	preflightRevision, grantRevision int64,
) bool {
	if snapshot.Preflight == nil || snapshot.CheckpointRevision != 0 || snapshot.Fenced != nil ||
		snapshot.PreflightRevision != preflightRevision || !admission.Replay || admission.Revision != grantRevision ||
		!validManagedPostgresRollbackFenceGrant(attempt, preflightRevision, admission.Revision, admission.AdmittedAt) ||
		admission.AdmittedAt.Before(
			snapshot.Preflight.ObservedAt,
		) || validateManagedPostgresRollbackSelection(attempt, snapshot) != nil {
		return false
	}
	if _, err := validateManagedPostgresRollbackPreflightObservation(attempt, snapshot, *snapshot.Preflight); err != nil {
		return false
	}
	progress, err := snapshot.Progress.Begin(snapshot.Plan)
	return err == nil && progress.Pending != nil && *progress.Pending == admission.Effect
}

func EncodeManagedPostgresRollbackFencedRecoveryDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackFenceAdmission,
	scope ManagedPostgresRollbackFencedRecoveryScope,
) (*agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryDelivery, error) {
	if !validManagedPostgresRollbackFencedRecoveryAdmission(attempt, snapshot, admission, scope) {
		return nil, invalidBackingChangeDelivery()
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
	return &agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryDelivery{
		Scope: encodeManagedPostgresRollbackFencedRecoveryScope(request, scope), Assignment: assignment, Grant: grant,
	}, nil
}

// OpenManagedPostgresRollbackFencedRecoveryDelivery returns the original
// running attempt and replay-only fence grant without rebinding the attempt.
func OpenManagedPostgresRollbackFencedRecoveryDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryDelivery,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, ManagedPostgresRollbackFenceAdmission, ManagedPostgresRollbackFencedRecoveryScope, error) {
	var zeroAssignment ManagedPostgresRollbackAssignment
	var zeroAdmission ManagedPostgresRollbackFenceAdmission
	var zeroScope ManagedPostgresRollbackFencedRecoveryScope
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroScope, invalidBackingChangeDelivery()
	}
	attempt, scope, err := openManagedPostgresRollbackFencedRecoveryScope(wire.GetScope(), authenticated)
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
	if err != nil || !validManagedPostgresRollbackFencedRecoveryAdmission(attempt, snapshot, admission, scope) {
		return workexecution.Attempt{}, zeroAssignment, zeroAdmission, zeroScope, invalidBackingChangeDelivery()
	}
	return attempt, snapshot, admission, scope, nil
}

func ClearManagedPostgresRollbackFencedRecoveryDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryDelivery,
) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.ManagedPostgresRollback)
		wire.Assignment = nil
	}
}

func EncodeManagedPostgresRollbackFencedRecoveryReport(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackFencedObservation,
) (*agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryReport, error) {
	scope := managedPostgresRollbackFencedRecoveryObservationScope(observed)
	if !scope.valid(attempt, scope.Recovery.Actor) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRollbackFenceGrantRequest(attempt, observed.PreflightRevision)
	if err != nil {
		return nil, err
	}
	readback, err := encodeManagedPostgresRollbackFencedReport(attempt, observed)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryReport{
		Scope: encodeManagedPostgresRollbackFencedRecoveryScope(request, scope), Readback: readback,
	}, nil
}

func OpenManagedPostgresRollbackFencedRecoveryReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryReport,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackFencedObservation, error) {
	var zero ManagedPostgresRollbackFencedObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, scope, err := openManagedPostgresRollbackFencedRecoveryScope(wire.GetScope(), authenticated)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	fromReport, observed, err := openManagedPostgresRollbackFencedReport(wire.GetReadback(), attempt.Executor, scope)
	if err != nil || !workexecution.SameAssignment(attempt, fromReport) ||
		!attempt.StartedAt.Equal(*fromReport.StartedAt) ||
		observed.GrantRevision != scope.GrantRevision {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, observed, nil
}

func EncodeManagedPostgresRollbackFencedRecoveryAck(
	report *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryReport,
	revision int64,
	proof workexecution.Input,
	next ...*agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryDelivery,
) (*agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryAck, error) {
	if len(next) > 1 {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryAck{Accepted: proto.CloneOf(report),
		ReceiptRevision: revision, Proof: managedEndpointWireReference(proof)}
	if len(next) == 1 {
		wire.OriginalRecovery = proto.CloneOf(next[0])
	}
	if _, err := OpenManagedPostgresRollbackFencedRecoveryAck(wire, report); err != nil {
		ClearManagedPostgresRollbackFencedRecoveryAck(wire)
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackFencedRecoveryAck(wire *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryReport,
) (ManagedPostgresRollbackFencedReceipt, error) {
	var zero ManagedPostgresRollbackFencedReceipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, observed, err := OpenManagedPostgresRollbackFencedRecoveryReport(
		expectedReport,
		managedRollbackFencedRecoveryActor(expectedReport.GetScope()),
	)
	proof := managedEndpointInput(wire.GetProof())
	if err != nil || wire.GetReceiptRevision() <= observed.Recovery.Revision ||
		!validManagedEndpointReference(attempt, proof) || proof == observed.PreflightEvidence {
		return zero, invalidBackingChangeDelivery()
	}
	if next := wire.GetOriginalRecovery(); next != nil {
		bound, snapshot, scope, _, err := OpenManagedPostgresRollbackOriginalRecoveryDelivery(
			next,
			observed.Recovery.Actor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, bound) || !attempt.StartedAt.Equal(*bound.StartedAt) ||
			snapshot.FenceRevision != wire.GetReceiptRevision() || snapshot.FenceProof != proof ||
			snapshot.Fenced == nil || *snapshot.Fenced != observed || scope.AdmittedAt.Before(observed.ObservedAt) {
			return zero, invalidBackingChangeDelivery()
		}
	}
	return ManagedPostgresRollbackFencedReceipt{Revision: wire.GetReceiptRevision(), Proof: proof}, nil
}

func ClearManagedPostgresRollbackFencedRecoveryAck(
	wire *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryAck,
) {
	if next := wire.GetOriginalRecovery(); next != nil {
		ClearManagedPostgresRollbackOriginalRecoveryDelivery(next)
		wire.OriginalRecovery = nil
	}
}

func encodeManagedPostgresRollbackFencedRecoveryScope(
	original *agentpb.BackingChangeManagedPostgresRollbackFenceGrantRequest,
	scope ManagedPostgresRollbackFencedRecoveryScope,
) *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryScope {
	recovery := scope.Recovery
	wire := &agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryScope{Original: original,
		ActorHostId: recovery.Actor.HostID, ActorAgentId: recovery.Actor.AgentID, ActorGeneration: recovery.Actor.Generation,
		RecoveryRevision: recovery.Revision, AdmittedAtUnixNano: recovery.AdmittedAt.UnixNano(), ExpiresAtUnixNano: recovery.ExpiresAt.UnixNano(),
		GrantRevision: scope.GrantRevision, DisabledRevision: scope.DisabledRevision, ShutdownRevision: scope.ShutdownRevision,
		ShutdownAdmittedAtUnixNano: scope.ShutdownAdmittedAt.UnixNano()}
	if scope.Takeover != (ManagedPostgresRollbackShutdownTakeoverScope{}) {
		wire.Takeover = encodeManagedPostgresRollbackShutdownTakeoverScope(proto.CloneOf(original), scope.Takeover)
	}
	return wire
}

func openManagedPostgresRollbackFencedRecoveryScope(
	wire *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryScope,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackFencedRecoveryScope, error) {
	request := wire.GetOriginal()
	attempt, preflightRevision, err := OpenManagedPostgresRollbackFenceGrantRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	scope := ManagedPostgresRollbackFencedRecoveryScope{
		PreflightRevision:  preflightRevision,
		GrantRevision:      wire.GetGrantRevision(),
		DisabledRevision:   wire.GetDisabledRevision(),
		ShutdownRevision:   wire.GetShutdownRevision(),
		ShutdownAdmittedAt: time.Unix(0, wire.GetShutdownAdmittedAtUnixNano()).UTC(),
		Recovery: ManagedPostgresRollbackServingRecovery{Actor: managedRollbackFencedRecoveryActor(wire),
			Revision: wire.GetRecoveryRevision(), AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).UTC(),
			ExpiresAt: time.Unix(0, wire.GetExpiresAtUnixNano()).UTC()},
	}
	if takeover := wire.GetTakeover(); takeover != nil {
		_, parsed, err := openManagedPostgresRollbackShutdownTakeoverScope(
			takeover,
			managedRollbackShutdownTakeoverActor(takeover),
		)
		if err != nil || !proto.Equal(takeover.GetOriginal(), request) {
			return workexecution.Attempt{}, ManagedPostgresRollbackFencedRecoveryScope{}, invalidBackingChangeDelivery()
		}
		scope.Takeover = parsed
	}
	if err != nil || !scope.valid(attempt, authenticated) {
		return workexecution.Attempt{}, ManagedPostgresRollbackFencedRecoveryScope{}, invalidBackingChangeDelivery()
	}
	return attempt, scope, nil
}

func managedRollbackFencedRecoveryActor(
	wire *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryScope,
) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetActorHostId(),
		AgentID:    wire.GetActorAgentId(),
		Generation: wire.GetActorGeneration(),
	}
}
