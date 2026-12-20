package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const MySQLVerifyServingReadbackExchangeKind = "backing_change_mysql_verify_serving_readback"

type MySQLVerifyServingReadbackScope struct {
	Forward               workexecution.Attempt
	Replacement           workexecution.Identity
	Grant                 backingchange.Effect
	GrantRevision         int64
	EndpointRevision      int64
	LeaseRevision         int64
	AdmittedAt, ExpiresAt time.Time
}

func EncodeMySQLVerifyServingReadbackDelivery(forward workexecution.Attempt, replacement workexecution.Identity,
	leaseRevision int64, admittedAt, expiresAt time.Time, assignment *agentpb.BackingChangeAssignment,
) (*agentpb.BackingChangeMySQLVerifyServingReadbackDelivery, error) {
	if forward.StartedAt == nil {
		return nil, invalidBackingChangeDelivery()
	}
	delivery := &agentpb.BackingChangeMySQLVerifyServingReadbackDelivery{
		Scope: &agentpb.BackingChangeMySQLVerifyServingReadbackScope{
			Endpoint: assignment.GetVerifiedMysqlEndpoint(), ForwardStartedAtUnixNano: forward.StartedAt.UnixNano(),
			ReplacementHostId: replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
			GrantRevision: assignment.GetPendingGrantRevision(), LeaseRevision: leaseRevision,
			AdmittedAtUnixNano: admittedAt.UnixNano(), ExpiresAtUnixNano: expiresAt.UnixNano(),
		},
		Assignment: assignment,
	}
	scope, _, err := OpenMySQLVerifyServingReadbackDelivery(delivery, replacement)
	if err != nil || !workexecution.SameAssignment(forward, scope.Forward) {
		return nil, invalidBackingChangeDelivery()
	}
	return proto.CloneOf(delivery), nil
}

func OpenMySQLVerifyServingReadbackDelivery(
	delivery *agentpb.BackingChangeMySQLVerifyServingReadbackDelivery,
	authenticated workexecution.Identity,
) (MySQLVerifyServingReadbackScope, *agentpb.BackingChangeAssignment, error) {
	if delivery == nil || RejectUnknown(delivery) != nil {
		return MySQLVerifyServingReadbackScope{}, nil, invalidBackingChangeDelivery()
	}
	scope, _, err := openMySQLVerifyServingReadbackScope(delivery.GetScope(), authenticated)
	if err != nil {
		return MySQLVerifyServingReadbackScope{}, nil, err
	}
	assignment := delivery.GetAssignment()
	bound, err := OpenBackingChangeAssignment(assignment, scope.Forward.Executor)
	if err != nil {
		return MySQLVerifyServingReadbackScope{}, nil, err
	}
	if !workexecution.SameAssignment(bound.Attempt, scope.Forward) ||
		bound.Plan.Operation != backingchange.RestoreInstance ||
		bound.Plan.Mode != backingchange.Direct ||
		len(bound.Cutover.Receipts) != 5 ||
		bound.Cutover.Pending == nil ||
		*bound.Cutover.Pending != scope.Grant ||
		bound.PendingGrantRevision != scope.GrantRevision ||
		!proto.Equal(assignment.GetVerifiedMysqlEndpoint(), delivery.GetScope().GetEndpoint()) {
		return MySQLVerifyServingReadbackScope{}, nil, invalidBackingChangeDelivery()
	}
	return scope, assignment, nil
}

// EncodeMySQLVerifyServingReadbackReport carries an authenticated replacement
// observation in the normal receipt format while retaining the distinct lease.
func EncodeMySQLVerifyServingReadbackReport(
	wire *agentpb.BackingChangeMySQLVerifyServingReadbackScope,
	observed MySQLServingWireObservation,
) (*agentpb.BackingChangeMySQLVerifyServingReadbackReport, error) {
	scope, _, err := openMySQLVerifyServingReadbackScope(wire, mysqlVerifyServingReadbackActor(wire))
	if err != nil {
		return nil, err
	}
	report, err := encodeMySQLServingReport(scope.Forward, observed, wire)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLVerifyServingReadbackReport{Observed: report}, nil
}

func OpenMySQLVerifyServingReadbackReport(
	report *agentpb.BackingChangeMySQLVerifyServingReadbackReport,
	authenticated workexecution.Identity,
) (MySQLVerifyServingReadbackScope, MySQLServingWireObservation, error) {
	if report == nil || RejectUnknown(report) != nil {
		return MySQLVerifyServingReadbackScope{}, MySQLServingWireObservation{}, invalidBackingChangeDelivery()
	}
	scope, _, err := openMySQLVerifyServingReadbackScope(report.GetObserved().GetRecovered(), authenticated)
	if err != nil {
		return MySQLVerifyServingReadbackScope{}, MySQLServingWireObservation{}, err
	}
	reported, err := DecodeMySQLServingReport(report.GetObserved())
	if err != nil {
		return MySQLVerifyServingReadbackScope{}, MySQLServingWireObservation{}, err
	}
	return scope, reported, nil
}

func ValidateMySQLVerifyServingReadbackAck(ack *agentpb.BackingChangeMySQLVerifyServingReadbackAck,
	expected *agentpb.BackingChangeMySQLVerifyServingReadbackReport, authenticated workexecution.Identity,
) error {
	if ack == nil || RejectUnknown(ack) != nil || expected != nil && !proto.Equal(expected, ack.GetAccepted()) {
		return invalidBackingChangeDelivery()
	}
	scope, _, err := OpenMySQLVerifyServingReadbackReport(ack.GetAccepted(), authenticated)
	if err != nil || ack.GetReceipt().GetReceiptRevision() <= scope.LeaseRevision {
		return invalidBackingChangeDelivery()
	}
	_, err = DecodeMySQLServingAck(ack.GetReceipt(), ack.GetAccepted().GetObserved())
	return err
}

func ClearMySQLVerifyServingReadbackDelivery(wire *agentpb.BackingChangeMySQLVerifyServingReadbackDelivery) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
}

func openMySQLVerifyServingReadbackScope(
	wire *agentpb.BackingChangeMySQLVerifyServingReadbackScope,
	authenticated workexecution.Identity,
) (MySQLVerifyServingReadbackScope, MySQLDirectEndpointWireObservation, error) {
	var zero MySQLVerifyServingReadbackScope
	var noEndpoint MySQLDirectEndpointWireObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, noEndpoint, invalidBackingChangeDelivery()
	}
	endpoint := wire.GetEndpoint()
	observed, err := DecodeMySQLDirectEndpointReport(endpoint.GetReport())
	if err != nil {
		return zero, noEndpoint, err
	}
	receipt, err := DecodeMySQLDirectEndpointAck(endpoint.GetAck(), endpoint.GetReport())
	if err != nil {
		return zero, noEndpoint, err
	}
	startReport := endpoint.GetReport().GetStarted()
	attempt := startReport.GetIntent().GetAttempt()
	forward, err := workexecution.DecodeAgentAttempt(attempt, rollbackEchoIdentity(attempt))
	if err != nil {
		return zero, noEndpoint, err
	}
	forwardStarted := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &forwardStarted
	replacement := mysqlVerifyServingReadbackActor(wire)
	admitted, expiry := time.Unix(0, wire.GetAdmittedAtUnixNano()).
		UTC(),
		time.Unix(0, wire.GetExpiresAtUnixNano()).
			UTC()
	if forward.Validate() != nil || !postgresRollbackWireInstant(forwardStarted) ||
		!forwardStarted.Before(forward.Deadline) ||
		forwardStarted.After(observed.Started.StartedAt) ||
		replacement != authenticated ||
		replacement.Validate() != nil ||
		replacement.HostID != forward.Executor.HostID ||
		replacement.Generation <= forward.Executor.Generation ||
		wire.GetGrantRevision() <= endpoint.GetAck().GetReceiptRevision() ||
		wire.GetLeaseRevision() <= wire.GetGrantRevision() ||
		!postgresRollbackWireInstant(admitted) ||
		!postgresRollbackWireInstant(expiry) ||
		admitted.Before(observed.ObservedAt) ||
		!expiry.Equal(admitted.Add(MySQLReplacementReadbackTTL)) {
		return zero, noEndpoint, invalidBackingChangeDelivery()
	}
	if recovered := endpoint.GetReport().GetRecovered(); recovered != nil &&
		recovered.GetScope().GetForwardStartedAtUnixNano() != wire.GetForwardStartedAtUnixNano() {
		return zero, noEndpoint, invalidBackingChangeDelivery()
	}
	if recovered := startReport.GetRecovered(); recovered != nil &&
		recovered.GetScope().GetForwardStartedAtUnixNano() != wire.GetForwardStartedAtUnixNano() {
		return zero, noEndpoint, invalidBackingChangeDelivery()
	}
	grant := backingchange.Effect{Plan: forward.Input, Sequence: 6, Step: backingchange.VerifyServing,
		Target: receipt.Observed, After: receipt.Proof}
	return MySQLVerifyServingReadbackScope{Forward: forward, Replacement: replacement, Grant: grant,
		GrantRevision: wire.GetGrantRevision(), LeaseRevision: wire.GetLeaseRevision(), EndpointRevision: endpoint.GetAck().GetReceiptRevision(),
		AdmittedAt: admitted, ExpiresAt: expiry}, observed, nil
}

func mysqlVerifyServingReadbackActor(
	wire *agentpb.BackingChangeMySQLVerifyServingReadbackScope,
) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}
