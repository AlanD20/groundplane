package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const MySQLFinalDataReadbackExchangeKind = "backing_change_mysql_final_data_readback"

type MySQLFinalDataReadbackScope struct {
	Forward               workexecution.Attempt
	Replacement           workexecution.Identity
	GrantRevision         int64
	LeaseRevision         int64
	AdmittedAt, ExpiresAt time.Time
}

func EncodeMySQLFinalDataReadbackDelivery(forward workexecution.Attempt, replacement workexecution.Identity,
	leaseRevision int64, admittedAt, expiresAt time.Time, assignment *agentpb.BackingChangeAssignment,
	delivery *agentpb.BackingChangeMySQLFinalDataDelivery,
) (*agentpb.BackingChangeMySQLFinalDataReadbackDelivery, error) {
	if forward.StartedAt == nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeMySQLFinalDataReadbackDelivery{
		Scope: &agentpb.BackingChangeMySQLFinalDataReadbackScope{
			Original: delivery.GetScope(), ForwardStartedAtUnixNano: forward.StartedAt.UnixNano(),
			ReplacementHostId: replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
			LeaseRevision: leaseRevision, AdmittedAtUnixNano: admittedAt.UnixNano(), ExpiresAtUnixNano: expiresAt.UnixNano(),
		},
		Assignment: assignment,
		Delivery:   delivery,
	}
	scope, _, _, err := OpenMySQLFinalDataReadbackDelivery(wire, replacement)
	if err != nil || !workexecution.SameAssignment(forward, scope.Forward) {
		return nil, invalidBackingChangeDelivery()
	}
	return proto.CloneOf(wire), nil
}

func OpenMySQLFinalDataReadbackDelivery(
	wire *agentpb.BackingChangeMySQLFinalDataReadbackDelivery,
	authenticated workexecution.Identity,
) (MySQLFinalDataReadbackScope, BoundBackingChange, MySQLFenceCandidateEvidence, error) {
	var noScope MySQLFinalDataReadbackScope
	var noBound BoundBackingChange
	var noCandidate MySQLFenceCandidateEvidence
	if wire == nil || RejectUnknown(wire) != nil {
		return noScope, noBound, noCandidate, invalidBackingChangeDelivery()
	}
	scope, err := openMySQLFinalDataReadbackScope(wire.GetScope(), authenticated)
	if err != nil {
		return noScope, noBound, noCandidate, err
	}
	bound, err := OpenBackingChangeAssignment(wire.GetAssignment(), scope.Forward.Executor)
	if err != nil {
		return noScope, noBound, noCandidate, err
	}
	pending := bound.Cutover.Pending
	delivery := wire.GetDelivery()
	if bound.Plan.Mode != backingchange.Direct || bound.Plan.Operation != backingchange.RestoreInstance ||
		bound.Runtime.GetMysqlRestoreTool() == nil || len(bound.Cutover.Receipts) != 2 || pending == nil ||
		pending.Step != backingchange.VerifyFinalData || bound.PendingGrantRevision != scope.GrantRevision ||
		!proto.Equal(delivery.GetScope(), wire.GetScope().GetOriginal()) {
		return noScope, noBound, noCandidate, invalidBackingChangeDelivery()
	}
	candidateAt := delivery.GetCandidate().GetGrantedAt().AsTime()
	candidate, err := openMySQLFinalDataDelivery(
		delivery,
		bound,
		scope.Forward,
		*pending,
		scope.GrantRevision,
		candidateAt,
		scope.AdmittedAt,
	)
	if err != nil {
		return noScope, noBound, noCandidate, err
	}
	return scope, bound, candidate, nil
}

func EncodeMySQLFinalDataReadbackReport(
	scope *agentpb.BackingChangeMySQLFinalDataReadbackScope,
	proof MySQLFinalDataReport,
) (*agentpb.BackingChangeMySQLFinalDataReadbackReport, error) {
	observed, err := EncodeMySQLFinalDataReport(scope.GetOriginal(), proof)
	if err != nil {
		return nil, err
	}
	observed.Recovered = proto.CloneOf(scope)
	wire := &agentpb.BackingChangeMySQLFinalDataReadbackReport{Observed: observed}
	if _, _, err := OpenMySQLFinalDataReadbackReport(wire, mySQLFinalDataReadbackActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenMySQLFinalDataReadbackReport(
	wire *agentpb.BackingChangeMySQLFinalDataReadbackReport,
	authenticated workexecution.Identity,
) (MySQLFinalDataReadbackScope, MySQLFinalDataReport, error) {
	var noScope MySQLFinalDataReadbackScope
	var noReport MySQLFinalDataReport
	if wire == nil || RejectUnknown(wire) != nil {
		return noScope, noReport, invalidBackingChangeDelivery()
	}
	observed := wire.GetObserved()
	scope, err := openMySQLFinalDataReadbackScope(observed.GetRecovered(), authenticated)
	if err != nil {
		return noScope, noReport, err
	}
	proof, err := DecodeMySQLFinalDataReport(observed)
	return scope, proof, err
}

func ValidateMySQLFinalDataReadbackAck(ack *agentpb.BackingChangeMySQLFinalDataReadbackAck,
	expected *agentpb.BackingChangeMySQLFinalDataReadbackReport, authenticated workexecution.Identity,
) error {
	if ack == nil || RejectUnknown(ack) != nil || (expected != nil && !proto.Equal(expected, ack.GetAccepted())) {
		return invalidBackingChangeDelivery()
	}
	scope, _, err := OpenMySQLFinalDataReadbackReport(ack.GetAccepted(), authenticated)
	if err != nil || ack.GetReceipt().GetReceiptRevision() <= scope.LeaseRevision {
		return invalidBackingChangeDelivery()
	}
	_, err = DecodeMySQLFinalDataAck(ack.GetReceipt(), ack.GetAccepted().GetObserved())
	return err
}

func ClearMySQLFinalDataReadbackDelivery(wire *agentpb.BackingChangeMySQLFinalDataReadbackDelivery) {
	ClearMySQLFenceReadbackDelivery(&agentpb.BackingChangeMySQLFenceReadbackDelivery{Assignment: wire.GetAssignment()})
	if wire != nil {
		wire.Assignment = nil
		wire.Delivery = nil
	}
}

func openMySQLFinalDataReadbackScope(
	wire *agentpb.BackingChangeMySQLFinalDataReadbackScope,
	authenticated workexecution.Identity,
) (MySQLFinalDataReadbackScope, error) {
	var zero MySQLFinalDataReadbackScope
	original := wire.GetOriginal()
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	if _, err := MySQLFinalDataScopeRoute(original); err != nil {
		return zero, err
	}
	attempt := original.GetAttempt()
	forward, err := workexecution.DecodeAgentAttempt(attempt, rollbackEchoIdentity(attempt))
	if err != nil {
		return zero, err
	}
	started := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &started
	replacement := mySQLFinalDataReadbackActor(wire)
	admitted, expires := time.Unix(0, wire.GetAdmittedAtUnixNano()).
		UTC(),
		time.Unix(0, wire.GetExpiresAtUnixNano()).
			UTC()
	if forward.Validate() != nil || forward.Direction != workexecution.Forward ||
		!postgresRollbackWireInstant(started) ||
		replacement != authenticated ||
		replacement.Validate() != nil ||
		replacement.HostID != forward.Executor.HostID ||
		replacement.Generation <= forward.Executor.Generation ||
		wire.GetLeaseRevision() <= original.GetGrantRevision() ||
		!postgresRollbackWireInstant(admitted) ||
		!postgresRollbackWireInstant(expires) ||
		admitted.Before(started) ||
		!expires.Equal(admitted.Add(MySQLReplacementReadbackTTL)) {
		return zero, invalidBackingChangeDelivery()
	}
	return MySQLFinalDataReadbackScope{
		Forward:       forward,
		Replacement:   replacement,
		GrantRevision: original.GetGrantRevision(),
		LeaseRevision: wire.GetLeaseRevision(),
		AdmittedAt:    admitted,
		ExpiresAt:     expires,
	}, nil
}

func mySQLFinalDataReadbackActor(wire *agentpb.BackingChangeMySQLFinalDataReadbackScope) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}

func validateRecoveredMySQLFinalData(wire *agentpb.BackingChangeMySQLFinalDataReport, observedAt time.Time) error {
	recovered := wire.GetRecovered()
	if recovered == nil {
		return nil
	}
	scope, err := openMySQLFinalDataReadbackScope(recovered, mySQLFinalDataReadbackActor(recovered))
	if err != nil || !proto.Equal(recovered.GetOriginal(), wire.GetScope()) ||
		observedAt.Before(scope.AdmittedAt) || !observedAt.Before(scope.ExpiresAt) {
		return invalidBackingChangeDelivery()
	}
	return nil
}
