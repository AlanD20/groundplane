package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const MySQLFenceReadbackExchangeKind = "backing_change_mysql_fence_readback"

type MySQLFenceReadbackScope struct {
	Forward               workexecution.Attempt
	Replacement           workexecution.Identity
	GrantedAt             time.Time
	GrantRevision         int64
	LeaseRevision         int64
	AdmittedAt, ExpiresAt time.Time
	Disabled, Shutdown    MySQLFenceActionAcknowledgement
}

func EncodeMySQLFenceReadbackDelivery(forward workexecution.Attempt, replacement workexecution.Identity,
	leaseRevision int64, admittedAt, expiresAt time.Time, assignment *agentpb.BackingChangeAssignment,
	candidate *agentpb.BackingChangeMySQLFenceCandidateDelivery, disabled, shutdown MySQLFenceActionAcknowledgement,
) (*agentpb.BackingChangeMySQLFenceReadbackDelivery, error) {
	if forward.StartedAt == nil {
		return nil, invalidBackingChangeDelivery()
	}
	original := candidate.GetScope()
	disabledWire, err := encodeMySQLFenceReadbackAction(original, disabled)
	if err != nil {
		return nil, err
	}
	shutdownWire, err := encodeMySQLFenceReadbackAction(original, shutdown)
	if err != nil {
		return nil, err
	}
	delivery := &agentpb.BackingChangeMySQLFenceReadbackDelivery{Scope: &agentpb.BackingChangeMySQLFenceReadbackScope{
		Original: original, ForwardStartedAtUnixNano: forward.StartedAt.UnixNano(), OriginalGrantedAtUnixNano: candidate.GetGrantedAt().AsTime().UnixNano(),
		ReplacementHostId: replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		LeaseRevision: leaseRevision, AdmittedAtUnixNano: admittedAt.UnixNano(), ExpiresAtUnixNano: expiresAt.UnixNano(),
		Disabled: disabledWire, Shutdown: shutdownWire,
	}, Assignment: assignment, Candidate: candidate}
	scope, _, _, err := OpenMySQLFenceReadbackDelivery(delivery, replacement)
	if err != nil || !workexecution.SameAssignment(forward, scope.Forward) {
		return nil, invalidBackingChangeDelivery()
	}
	return proto.CloneOf(delivery), nil
}

func OpenMySQLFenceReadbackDelivery(
	wire *agentpb.BackingChangeMySQLFenceReadbackDelivery,
	authenticated workexecution.Identity,
) (MySQLFenceReadbackScope, BoundBackingChange, MySQLFenceCandidateEvidence, error) {
	var zero MySQLFenceReadbackScope
	var noBound BoundBackingChange
	var noCandidate MySQLFenceCandidateEvidence
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, noBound, noCandidate, invalidBackingChangeDelivery()
	}
	scope, err := openMySQLFenceReadbackScope(wire.GetScope(), authenticated)
	if err != nil {
		return zero, noBound, noCandidate, err
	}
	bound, err := OpenBackingChangeAssignment(wire.GetAssignment(), scope.Forward.Executor)
	if err != nil {
		return zero, noBound, noCandidate, err
	}
	pending := bound.Cutover.Pending
	if !workexecution.SameAssignment(bound.Attempt, scope.Forward) || len(bound.Cutover.Receipts) != 1 ||
		pending == nil ||
		pending.Step != backingchange.FenceOriginal ||
		pending.Sequence != 2 ||
		bound.PendingGrantRevision != scope.GrantRevision ||
		!proto.Equal(wire.GetCandidate().GetScope(), wire.GetScope().GetOriginal()) ||
		!wire.GetCandidate().GetGrantedAt().AsTime().Equal(scope.GrantedAt) {
		return zero, noBound, noCandidate, invalidBackingChangeDelivery()
	}
	if bound.Prior != nil {
		if scope.Shutdown.Recorded == nil || scope.Shutdown.Recorded.Target != bound.Prior.Target {
			return zero, noBound, noCandidate, invalidBackingChangeDelivery()
		}
	} else if bound.PriorAbsence == nil || scope.Shutdown.Recorded != nil {
		return zero, noBound, noCandidate, invalidBackingChangeDelivery()
	}
	candidate, err := OpenMySQLFenceCandidateDelivery(
		wire.GetCandidate(),
		bound,
		scope.Forward,
		*pending,
		scope.GrantRevision,
		scope.GrantedAt,
	)
	if err != nil {
		return zero, noBound, noCandidate, err
	}
	return scope, bound, candidate, nil
}

func EncodeMySQLFenceReadbackReport(wire *agentpb.BackingChangeMySQLFenceReadbackScope, proof MySQLFenceObservation,
) (*agentpb.BackingChangeMySQLFenceReadbackReport, error) {
	report, err := encodeMySQLFenceReport(wire.GetOriginal(), proof, wire)
	if err != nil {
		return nil, err
	}
	recovered := &agentpb.BackingChangeMySQLFenceReadbackReport{Observed: report}
	if _, _, err := OpenMySQLFenceReadbackReport(recovered, mysqlFenceReadbackActor(wire)); err != nil {
		return nil, err
	}
	return recovered, nil
}

func OpenMySQLFenceReadbackReport(
	wire *agentpb.BackingChangeMySQLFenceReadbackReport,
	authenticated workexecution.Identity,
) (MySQLFenceReadbackScope, MySQLFenceObservation, error) {
	if wire == nil || RejectUnknown(wire) != nil {
		return MySQLFenceReadbackScope{}, MySQLFenceObservation{}, invalidBackingChangeDelivery()
	}
	scope, err := openMySQLFenceReadbackScope(wire.GetObserved().GetRecovered(), authenticated)
	if err != nil {
		return MySQLFenceReadbackScope{}, MySQLFenceObservation{}, err
	}
	observed, err := DecodeMySQLFenceReport(wire.GetObserved())
	if err != nil {
		return MySQLFenceReadbackScope{}, MySQLFenceObservation{}, err
	}
	return scope, observed, nil
}

func ValidateMySQLFenceReadbackAck(ack *agentpb.BackingChangeMySQLFenceReadbackAck,
	expected *agentpb.BackingChangeMySQLFenceReadbackReport, authenticated workexecution.Identity,
) error {
	if ack == nil || RejectUnknown(ack) != nil || expected != nil && !proto.Equal(expected, ack.GetAccepted()) {
		return invalidBackingChangeDelivery()
	}
	scope, _, err := OpenMySQLFenceReadbackReport(ack.GetAccepted(), authenticated)
	if err != nil || ack.GetReceipt().GetReceiptRevision() <= scope.LeaseRevision {
		return invalidBackingChangeDelivery()
	}
	_, err = DecodeMySQLFenceReceiptAck(ack.GetReceipt(), ack.GetAccepted().GetObserved())
	return err
}

func ClearMySQLFenceReadbackDelivery(wire *agentpb.BackingChangeMySQLFenceReadbackDelivery) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
	if wire != nil {
		wire.Candidate = nil
	}
}

func openMySQLFenceReadbackScope(
	wire *agentpb.BackingChangeMySQLFenceReadbackScope,
	authenticated workexecution.Identity,
) (MySQLFenceReadbackScope, error) {
	var zero MySQLFenceReadbackScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	original := wire.GetOriginal()
	if _, err := MySQLFenceCandidateRoute(original); err != nil {
		return zero, err
	}
	attempt := original.GetAttempt()
	forward, err := workexecution.DecodeAgentAttempt(attempt, rollbackEchoIdentity(attempt))
	if err != nil {
		return zero, err
	}
	startedAt := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &startedAt
	replacement := mysqlFenceReadbackActor(wire)
	granted := time.Unix(0, wire.GetOriginalGrantedAtUnixNano()).UTC()
	admitted, expiry := time.Unix(0, wire.GetAdmittedAtUnixNano()).
		UTC(),
		time.Unix(0, wire.GetExpiresAtUnixNano()).
			UTC()
	if forward.Validate() != nil || forward.Direction != workexecution.Forward ||
		!postgresRollbackWireInstant(startedAt) ||
		!postgresRollbackWireInstant(granted) ||
		granted.Before(startedAt) ||
		!granted.Before(forward.Deadline) ||
		replacement != authenticated ||
		replacement.Validate() != nil ||
		replacement.HostID != forward.Executor.HostID ||
		replacement.Generation <= forward.Executor.Generation ||
		wire.GetLeaseRevision() <= original.GetGrantRevision() ||
		!postgresRollbackWireInstant(admitted) ||
		!postgresRollbackWireInstant(expiry) ||
		admitted.Before(granted) ||
		!expiry.Equal(admitted.Add(MySQLReplacementReadbackTTL)) {
		return zero, invalidBackingChangeDelivery()
	}
	disabled, err := openMySQLFenceReadbackAction(
		original,
		wire.GetDisabled(),
		backingchange.MySQLFenceDisableRestart,
		wire.GetLeaseRevision(),
	)
	if err != nil {
		return zero, err
	}
	shutdown, err := openMySQLFenceReadbackAction(
		original,
		wire.GetShutdown(),
		backingchange.MySQLFenceRequestShutdown,
		wire.GetLeaseRevision(),
	)
	if err != nil {
		return zero, err
	}
	if disabled.Recorded != nil && (shutdown.Recorded == nil || disabled.Revision >= shutdown.Revision ||
		disabled.Recorded.Target != shutdown.Recorded.Target || disabled.Recorded.Storage != shutdown.Recorded.Storage) {
		return zero, invalidBackingChangeDelivery()
	}
	if shutdown.Recorded != nil {
		policy := shutdown.Recorded.Target.RestartPolicy.Name
		if (disabled.Recorded != nil) != (policy != "" && policy != "no") {
			return zero, invalidBackingChangeDelivery()
		}
	}
	return MySQLFenceReadbackScope{
		Forward:       forward,
		Replacement:   replacement,
		GrantedAt:     granted,
		GrantRevision: original.GetGrantRevision(),
		LeaseRevision: wire.GetLeaseRevision(),
		AdmittedAt:    admitted,
		ExpiresAt:     expiry,
		Disabled:      disabled,
		Shutdown:      shutdown,
	}, nil
}

func encodeMySQLFenceReadbackAction(
	original *agentpb.BackingChangeMySQLFenceCandidateRequest,
	proof MySQLFenceActionAcknowledgement,
) (*agentpb.BackingChangeMySQLFenceActionAck, error) {
	if proof.Recorded == nil && proof.Revision == 0 && !proof.First {
		return nil, nil
	}
	if proof.Recorded == nil || proof.First {
		return nil, invalidBackingChangeDelivery()
	}
	lookup, err := EncodeMySQLFenceActionRequest(original, proof.Recorded.Action, proof.Recorded.Storage, nil)
	if err != nil {
		return nil, err
	}
	return EncodeMySQLFenceActionAck(lookup, proof)
}

func openMySQLFenceReadbackAction(
	original *agentpb.BackingChangeMySQLFenceCandidateRequest,
	wire *agentpb.BackingChangeMySQLFenceActionAck,
	action backingchange.MySQLFenceAction,
	leaseRevision int64,
) (MySQLFenceActionAcknowledgement, error) {
	var zero MySQLFenceActionAcknowledgement
	if wire == nil {
		return zero, nil
	}
	request := wire.GetRequest()
	proof, err := DecodeMySQLFenceActionAck(wire, request)
	if err != nil || !request.GetLookup() || !proto.Equal(request.GetScope(), original) || proof.Recorded == nil ||
		proof.First || proof.Recorded.Action != action || proof.Revision >= leaseRevision {
		return zero, invalidBackingChangeDelivery()
	}
	return proof, nil
}

func mysqlFenceReadbackActor(wire *agentpb.BackingChangeMySQLFenceReadbackScope) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}

func validateMySQLFenceReadbackObservation(
	wire *agentpb.BackingChangeMySQLFenceReport,
	observation MySQLFenceObservation,
) error {
	recovered := wire.GetRecovered()
	if recovered == nil {
		return nil
	}
	scope, err := openMySQLFenceReadbackScope(recovered, mysqlFenceReadbackActor(recovered))
	if err != nil || !proto.Equal(wire.GetScope(), recovered.GetOriginal()) ||
		observation.ObservedAt.Before(scope.AdmittedAt) ||
		!observation.ObservedAt.Before(scope.ExpiresAt) {
		return invalidBackingChangeDelivery()
	}
	record := scope.Shutdown.Recorded
	if present := observation.Present; present != nil {
		if record == nil || present.ContainerID != record.Target.ContainerID ||
			!present.StartedAt.Equal(record.Target.StartedAt) ||
			present.Storage != record.Storage ||
			present.EngineLogPrefix != record.EngineLogPrefix ||
			present.FinishedAt.Before(scope.GrantedAt) ||
			!present.FinishedAt.Before(scope.Forward.Deadline) {
			return invalidBackingChangeDelivery()
		}
	} else if record != nil {
		return invalidBackingChangeDelivery()
	}
	return nil
}
