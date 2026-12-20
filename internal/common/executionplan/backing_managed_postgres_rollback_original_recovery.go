package executionplan

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const ManagedPostgresRollbackOriginalRecoveryExchangeKind = "backing_change_managed_postgres_rollback_original_recovery"

// ValidManagedPostgresRollbackOriginalRecordTime preserves the old deadline for
// ordinary reports and accepts a separately bounded replacement observation.
func ValidManagedPostgresRollbackOriginalRecordTime(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackOriginalObservation,
	recordedAt time.Time,
) bool {
	if !canonicalManagedPostgresRollbackInstant(recordedAt) ||
		!validManagedPostgresRollbackOriginalShape(attempt, observation) ||
		recordedAt.Before(observation.ObservedAt) {
		return false
	}
	if observation.Recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return recordedAt.Before(attempt.Deadline)
	}
	return !recordedAt.After(observation.Recovery.ExpiresAt)
}

// ValidateManagedPostgresRollbackOriginalRecoveryObservation binds the
// replacement readback to the exact fenced pair and unchanged current route.
// The store independently checks the authenticated actor and durable lease.
func ValidateManagedPostgresRollbackOriginalRecoveryObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	observation ManagedPostgresRollbackOriginalObservation,
) error {
	if !validManagedPostgresRollbackOriginalRecoveryAnchor(attempt, snapshot, observation.Recovery) {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackOriginalObservation(attempt, snapshot, observation)
}

func validManagedPostgresRollbackOriginalRecoveryAnchor(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	recovery ManagedPostgresRollbackServingRecovery,
) bool {
	return snapshot.Fenced != nil && snapshot.CheckpointRevision == snapshot.FenceRevision &&
		snapshot.OriginalVerified == nil &&
		recovery.valid(attempt, recovery.Actor, snapshot.FenceRevision) &&
		!recovery.AdmittedAt.Before(snapshot.Fenced.ObservedAt)
}

func EncodeManagedPostgresRollbackOriginalRecoveryDelivery(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	recovery ManagedPostgresRollbackServingRecovery,
	artifact []byte,
) (*agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryDelivery, error) {
	if !validManagedPostgresRollbackOriginalRecoveryAnchor(attempt, snapshot, recovery) ||
		len(artifact) > MaximumPlanBytes || !matchesManagedPostgresOriginalArtifact(artifact, snapshot.Original) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRollbackOriginalArtifactRequest(
		attempt,
		snapshot.FenceRevision,
		snapshot.FenceProof,
	)
	if err != nil {
		return nil, err
	}
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryDelivery{
		Scope: encodeManagedPostgresRollbackOriginalRecoveryScope(
			request,
			recovery,
		), Assignment: assignment, OriginalArtifact: bytes.Clone(artifact),
	}, nil
}

// OpenManagedPostgresRollbackOriginalRecoveryDelivery returns the original
// running attempt without rebinding it to the replacement. Sealed physical
// artifact bytes are borrowed until the caller clears the delivery.
func OpenManagedPostgresRollbackOriginalRecoveryDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryDelivery,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, ManagedPostgresRollbackServingRecovery, []byte, error) {
	var zeroAssignment ManagedPostgresRollbackAssignment
	var zeroRecovery ManagedPostgresRollbackServingRecovery
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroRecovery, nil, invalidBackingChangeDelivery()
	}
	attempt, recovery, fenceRevision, proof, err := openManagedPostgresRollbackOriginalRecoveryScope(
		wire.GetScope(),
		authenticated,
	)
	if err != nil {
		return workexecution.Attempt{}, zeroAssignment, zeroRecovery, nil, err
	}
	assigned, snapshot, err := OpenManagedPostgresRollbackAssignment(wire.GetAssignment(), attempt.Executor)
	artifact := wire.GetOriginalArtifact()
	if err != nil || assigned.StartedAt == nil || !workexecution.SameAssignment(attempt, assigned) ||
		!attempt.StartedAt.Equal(*assigned.StartedAt) ||
		snapshot.FenceRevision != fenceRevision ||
		snapshot.FenceProof != proof ||
		!validManagedPostgresRollbackOriginalRecoveryAnchor(attempt, snapshot, recovery) ||
		len(artifact) > MaximumPlanBytes ||
		!matchesManagedPostgresOriginalArtifact(artifact, snapshot.Original) {
		return workexecution.Attempt{}, zeroAssignment, zeroRecovery, nil, invalidBackingChangeDelivery()
	}
	return attempt, snapshot, recovery, artifact, nil
}

func ClearManagedPostgresRollbackOriginalRecoveryDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryDelivery,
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

func EncodeManagedPostgresRollbackOriginalRecoveryReport(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackOriginalObservation,
) (*agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryReport, error) {
	if observed.Recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRollbackOriginalArtifactRequest(
		attempt,
		observed.FenceRevision,
		observed.FenceProof,
	)
	if err != nil {
		return nil, err
	}
	readback, err := encodeManagedPostgresRollbackOriginalReport(attempt, observed)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryReport{
		Scope: encodeManagedPostgresRollbackOriginalRecoveryScope(request, observed.Recovery), Readback: readback,
	}, nil
}

func OpenManagedPostgresRollbackOriginalRecoveryReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryReport,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackOriginalObservation, error) {
	var zero ManagedPostgresRollbackOriginalObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, recovery, fenceRevision, proof, err := openManagedPostgresRollbackOriginalRecoveryScope(
		wire.GetScope(),
		authenticated,
	)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	fromReport, observed, err := openManagedPostgresRollbackOriginalReport(
		wire.GetReadback(),
		attempt.Executor,
		recovery,
	)
	if err != nil || !workexecution.SameAssignment(attempt, fromReport) ||
		!attempt.StartedAt.Equal(*fromReport.StartedAt) ||
		observed.FenceRevision != fenceRevision ||
		observed.FenceProof != proof {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, observed, nil
}

func EncodeManagedPostgresRollbackOriginalRecoveryAck(
	report *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryReport,
	revision int64,
	proof workexecution.Input,
	next ...*agentpb.BackingChangeManagedPostgresRollbackStartTakeoverDelivery,
) (*agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryAck, error) {
	if len(next) > 1 {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryAck{Accepted: proto.CloneOf(report),
		ReceiptRevision: revision, Proof: managedEndpointWireReference(proof)}
	if len(next) == 1 {
		wire.StartTakeover = proto.CloneOf(next[0])
	}
	if _, err := OpenManagedPostgresRollbackOriginalRecoveryAck(wire, report); err != nil {
		ClearManagedPostgresRollbackOriginalRecoveryAck(wire)
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackOriginalRecoveryAck(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryReport,
) (ManagedPostgresRollbackOriginalReceipt, error) {
	var zero ManagedPostgresRollbackOriginalReceipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, observed, err := OpenManagedPostgresRollbackOriginalRecoveryReport(
		expectedReport,
		managedRollbackOriginalRecoveryActor(expectedReport.GetScope()),
	)
	proof := managedEndpointInput(wire.GetProof())
	if err != nil || wire.GetReceiptRevision() <= observed.Recovery.Revision ||
		!validManagedEndpointReference(attempt, proof) || proof == observed.FenceProof {
		return zero, invalidBackingChangeDelivery()
	}
	if next := wire.GetStartTakeover(); next != nil {
		bound, snapshot, scope, _, err := OpenManagedPostgresRollbackStartTakeoverDelivery(
			next,
			observed.Recovery.Actor,
		)
		if err != nil || !workexecution.SameAssignment(attempt, bound) || !attempt.StartedAt.Equal(*bound.StartedAt) ||
			snapshot.OriginalVerificationRevision != wire.GetReceiptRevision() || snapshot.OriginalVerificationProof != proof ||
			snapshot.OriginalVerified == nil || *snapshot.OriginalVerified != observed ||
			scope.AnchorRevision < wire.GetReceiptRevision() || scope.Recovery.AdmittedAt.Before(observed.ObservedAt) {
			return zero, invalidBackingChangeDelivery()
		}
	}
	return ManagedPostgresRollbackOriginalReceipt{Revision: wire.GetReceiptRevision(), Proof: proof}, nil
}

func ClearManagedPostgresRollbackOriginalRecoveryAck(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryAck,
) {
	if next := wire.GetStartTakeover(); next != nil {
		ClearManagedPostgresRollbackStartTakeoverDelivery(next)
		wire.StartTakeover = nil
	}
}

func encodeManagedPostgresRollbackOriginalRecoveryScope(
	original *agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactRequest,
	recovery ManagedPostgresRollbackServingRecovery,
) *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryScope {
	return &agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryScope{Original: original,
		ActorHostId: recovery.Actor.HostID, ActorAgentId: recovery.Actor.AgentID, ActorGeneration: recovery.Actor.Generation,
		RecoveryRevision: recovery.Revision, AdmittedAtUnixNano: recovery.AdmittedAt.UnixNano(), ExpiresAtUnixNano: recovery.ExpiresAt.UnixNano()}
}

func openManagedPostgresRollbackOriginalRecoveryScope(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryScope,
	authenticated workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackServingRecovery, int64, workexecution.Input, error) {
	var zero ManagedPostgresRollbackServingRecovery
	request := wire.GetOriginal()
	attempt, fenceRevision, proof, err := OpenManagedPostgresRollbackOriginalArtifactRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	recovery := ManagedPostgresRollbackServingRecovery{
		Actor:    managedRollbackOriginalRecoveryActor(wire),
		Revision: wire.GetRecoveryRevision(),
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
			UTC(),
		ExpiresAt: time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
	}
	if err != nil || !recovery.valid(attempt, authenticated, fenceRevision) {
		return workexecution.Attempt{}, zero, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, recovery, fenceRevision, proof, nil
}

func managedRollbackOriginalRecoveryActor(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryScope,
) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetActorHostId(),
		AgentID:    wire.GetActorAgentId(),
		Generation: wire.GetActorGeneration(),
	}
}
