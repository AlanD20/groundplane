package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const MySQLEndpointReadbackExchangeKind = "backing_change_mysql_endpoint_readback"

type MySQLEndpointReadbackScope struct {
	Forward               workexecution.Attempt
	Replacement           workexecution.Identity
	Grant                 backingchange.Effect
	GrantRevision         int64
	StartedRevision       int64
	LeaseRevision         int64
	AdmittedAt, ExpiresAt time.Time
}

func EncodeMySQLEndpointReadbackDelivery(forward workexecution.Attempt, replacement workexecution.Identity,
	leaseRevision int64, admittedAt, expiresAt time.Time, assignment *agentpb.BackingChangeAssignment,
) (*agentpb.BackingChangeMySQLEndpointReadbackDelivery, error) {
	if forward.StartedAt == nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeMySQLEndpointReadbackDelivery{Scope: &agentpb.BackingChangeMySQLEndpointReadbackScope{
		Started:                  assignment.GetVerifiedMysqlStarted(),
		ForwardStartedAtUnixNano: forward.StartedAt.UnixNano(),
		ReplacementHostId:        replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		GrantRevision: assignment.GetPendingGrantRevision(), LeaseRevision: leaseRevision,
		AdmittedAtUnixNano: admittedAt.UnixNano(), ExpiresAtUnixNano: expiresAt.UnixNano(),
	}, Assignment: assignment}
	scope, _, err := OpenMySQLEndpointReadbackDelivery(wire, replacement)
	if err != nil || !workexecution.SameAssignment(forward, scope.Forward) {
		return nil, invalidBackingChangeDelivery()
	}
	return proto.CloneOf(wire), nil
}

func OpenMySQLEndpointReadbackDelivery(
	wire *agentpb.BackingChangeMySQLEndpointReadbackDelivery,
	authenticated workexecution.Identity,
) (MySQLEndpointReadbackScope, *agentpb.BackingChangeAssignment, error) {
	var zero MySQLEndpointReadbackScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, _, err := openMySQLEndpointReadbackScope(wire.GetScope(), authenticated)
	if err != nil {
		return zero, nil, err
	}
	assignment := wire.GetAssignment()
	bound, err := OpenBackingChangeAssignment(assignment, scope.Forward.Executor)
	if err != nil {
		return zero, nil, err
	}
	if !workexecution.SameAssignment(bound.Attempt, scope.Forward) ||
		bound.Plan.Operation != backingchange.RestoreInstance ||
		bound.Plan.Mode != backingchange.Direct ||
		len(bound.Cutover.Receipts) != 4 ||
		bound.Cutover.Pending == nil ||
		*bound.Cutover.Pending != scope.Grant ||
		bound.PendingGrantRevision != scope.GrantRevision ||
		!proto.Equal(assignment.GetVerifiedMysqlStarted(), wire.GetScope().GetStarted()) {
		return zero, nil, invalidBackingChangeDelivery()
	}
	return scope, assignment, nil
}

// EncodeMySQLEndpointReadbackReport carries the physical endpoint observation,
// which must match the preceding Start receipt.
func EncodeMySQLEndpointReadbackReport(wire *agentpb.BackingChangeMySQLEndpointReadbackScope,
	started MySQLCandidateStartedWireObservation, alias string, observedAt time.Time,
) (*agentpb.BackingChangeMySQLEndpointReadbackReport, error) {
	scope, expected, err := openMySQLEndpointReadbackScope(wire, mysqlEndpointReadbackActor(wire))
	if err != nil || started != expected {
		return nil, invalidBackingChangeDelivery()
	}
	report := &agentpb.BackingChangeMySQLEndpointReadbackReport{
		Scope:              proto.CloneOf(wire),
		StartedAtUnixNano:  started.StartedAt.UnixNano(),
		Network:            started.Network,
		EndpointId:         started.EndpointID,
		Address:            started.Address,
		StableAlias:        alias,
		ObservedAtUnixNano: observedAt.UnixNano(),
	}
	if _, _, err := OpenMySQLEndpointReadbackReport(report, scope.Replacement); err != nil {
		return nil, err
	}
	return report, nil
}

func OpenMySQLEndpointReadbackReport(
	report *agentpb.BackingChangeMySQLEndpointReadbackReport,
	authenticated workexecution.Identity,
) (MySQLEndpointReadbackScope, MySQLDirectEndpointWireObservation, error) {
	var noScope MySQLEndpointReadbackScope
	var noObservation MySQLDirectEndpointWireObservation
	if report == nil || RejectUnknown(report) != nil {
		return noScope, noObservation, invalidBackingChangeDelivery()
	}
	scope, started, err := openMySQLEndpointReadbackScope(report.GetScope(), authenticated)
	observedAt := time.Unix(0, report.GetObservedAtUnixNano()).UTC()
	if err != nil || !observedAt.Before(scope.ExpiresAt) || observedAt.Before(scope.AdmittedAt) ||
		report.GetStartedAtUnixNano() != started.StartedAt.UnixNano() || report.GetNetwork() != started.Network ||
		report.GetEndpointId() != started.EndpointID || report.GetAddress() != started.Address ||
		report.GetStableAlias() == "" || len(report.GetStableAlias()) > 253 {
		return noScope, noObservation, invalidBackingChangeDelivery()
	}
	return scope, MySQLDirectEndpointWireObservation{Grant: scope.Grant, GrantRevision: scope.GrantRevision,
		ObservedAt: observedAt, StableAlias: report.GetStableAlias(), Started: started}, nil
}

func ValidateMySQLEndpointReadbackObservation(
	report *agentpb.BackingChangeMySQLEndpointReadbackReport,
	authenticated workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment,
) error {
	scope, observed, err := OpenMySQLEndpointReadbackReport(report, authenticated)
	if err != nil {
		return err
	}
	_, _, err = OpenMySQLEndpointReadbackDelivery(&agentpb.BackingChangeMySQLEndpointReadbackDelivery{
		Scope: report.GetScope(), Assignment: assignment,
	}, authenticated)
	if err != nil {
		return err
	}
	bound, err := OpenBackingChangeAssignment(assignment, scope.Forward.Executor)
	if err != nil || observed.StableAlias != backingendpoint.New(bound.Plan.Service) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func EncodeRecoveredMySQLDirectEndpoint(report *agentpb.BackingChangeMySQLEndpointReadbackReport,
) (*agentpb.BackingChangeMySQLDirectEndpointReport, error) {
	_, observed, err := OpenMySQLEndpointReadbackReport(report, mysqlEndpointReadbackActor(report.GetScope()))
	if err != nil {
		return nil, err
	}
	return encodeMySQLDirectEndpointReport(
		report.GetScope().GetStarted().GetReport(),
		observed.Grant,
		observed.GrantRevision,
		observed.ObservedAt,
		observed.StableAlias,
		report,
	)
}

func ValidateMySQLEndpointReadbackAck(ack *agentpb.BackingChangeMySQLEndpointReadbackAck,
	expected *agentpb.BackingChangeMySQLEndpointReadbackReport, authenticated workexecution.Identity,
) error {
	if ack == nil || RejectUnknown(ack) != nil || expected != nil && !proto.Equal(expected, ack.GetAccepted()) {
		return invalidBackingChangeDelivery()
	}
	scope, _, err := OpenMySQLEndpointReadbackReport(ack.GetAccepted(), authenticated)
	if err != nil || ack.GetReceipt().GetReceiptRevision() <= scope.LeaseRevision {
		return invalidBackingChangeDelivery()
	}
	projected, err := EncodeRecoveredMySQLDirectEndpoint(ack.GetAccepted())
	if err != nil {
		return err
	}
	_, err = DecodeMySQLDirectEndpointAck(ack.GetReceipt(), projected)
	return err
}

func ClearMySQLEndpointReadbackDelivery(wire *agentpb.BackingChangeMySQLEndpointReadbackDelivery) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
}

func openMySQLEndpointReadbackScope(
	wire *agentpb.BackingChangeMySQLEndpointReadbackScope,
	authenticated workexecution.Identity,
) (MySQLEndpointReadbackScope, MySQLCandidateStartedWireObservation, error) {
	var noScope MySQLEndpointReadbackScope
	var noObservation MySQLCandidateStartedWireObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return noScope, noObservation, invalidBackingChangeDelivery()
	}
	transcript := wire.GetStarted().GetReport()
	started, err := DecodeMySQLCandidateStartedReport(transcript)
	if err != nil {
		return noScope, noObservation, err
	}
	ack := wire.GetStarted().GetAck()
	receipt, err := DecodeMySQLCandidateStartedAck(ack, transcript)
	if err != nil {
		return noScope, noObservation, err
	}
	attempt := transcript.GetIntent().GetAttempt()
	forward, err := workexecution.DecodeAgentAttempt(attempt, rollbackEchoIdentity(attempt))
	if err != nil {
		return noScope, noObservation, err
	}
	forwardStarted := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &forwardStarted
	replacement := mysqlEndpointReadbackActor(wire)
	admitted, expiry := time.Unix(0, wire.GetAdmittedAtUnixNano()).
		UTC(),
		time.Unix(0, wire.GetExpiresAtUnixNano()).
			UTC()
	if forward.Validate() != nil || !postgresRollbackWireInstant(forwardStarted) ||
		!forwardStarted.Before(forward.Deadline) ||
		forwardStarted.After(started.StartedAt) ||
		replacement != authenticated ||
		replacement.Validate() != nil ||
		replacement.HostID != forward.Executor.HostID ||
		replacement.Generation <= forward.Executor.Generation ||
		wire.GetGrantRevision() <= ack.GetReceiptRevision() ||
		wire.GetLeaseRevision() <= wire.GetGrantRevision() ||
		!postgresRollbackWireInstant(admitted) ||
		!postgresRollbackWireInstant(expiry) ||
		admitted.Before(started.ObservedAt) ||
		!expiry.Equal(admitted.Add(MySQLReplacementReadbackTTL)) {
		return noScope, noObservation, invalidBackingChangeDelivery()
	}
	if recovery := transcript.GetRecovered(); recovery != nil &&
		recovery.GetScope().GetForwardStartedAtUnixNano() != wire.GetForwardStartedAtUnixNano() {
		return noScope, noObservation, invalidBackingChangeDelivery()
	}
	grant := backingchange.Effect{Plan: forward.Input, Sequence: 5, Step: backingchange.SwitchEndpoint,
		Target: receipt.Observed, After: receipt.Proof}
	return MySQLEndpointReadbackScope{Forward: forward, Replacement: replacement, Grant: grant,
		GrantRevision: wire.GetGrantRevision(), LeaseRevision: wire.GetLeaseRevision(), StartedRevision: ack.GetReceiptRevision(),
		AdmittedAt: admitted, ExpiresAt: expiry}, started, nil
}

func mysqlEndpointReadbackActor(wire *agentpb.BackingChangeMySQLEndpointReadbackScope) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}
