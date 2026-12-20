package executionplan

import (
	"net/netip"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const MySQLStartReadbackExchangeKind = "backing_change_mysql_start_readback"

type MySQLStartReadbackScope struct {
	Forward            workexecution.Attempt
	Replacement        workexecution.Identity
	Intent             MySQLCandidateStartWireIntent
	DispatchRevision   int64
	DispatchAdmittedAt time.Time
	LeaseRevision      int64
	AdmittedAt         time.Time
	ExpiresAt          time.Time
}

func EncodeMySQLStartReadbackDelivery(scope MySQLStartReadbackScope, assignment *agentpb.BackingChangeAssignment,
) (*agentpb.BackingChangeMySQLStartReadbackDelivery, error) {
	if !scope.valid(scope.Replacement) {
		return nil, invalidBackingChangeDelivery()
	}
	intent, err := EncodeMySQLCandidateStartRequest(scope.Forward, MySQLCandidateStartAdmit, scope.Intent)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeMySQLStartReadbackDelivery{Scope: &agentpb.BackingChangeMySQLStartReadbackScope{
		Intent: intent, ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(),
		ReplacementHostId: scope.Replacement.HostID, ReplacementAgentId: scope.Replacement.AgentID,
		ReplacementGeneration: scope.Replacement.Generation, DispatchRevision: scope.DispatchRevision,
		DispatchAdmittedAtUnixNano: scope.DispatchAdmittedAt.UnixNano(), LeaseRevision: scope.LeaseRevision,
		AdmittedAtUnixNano: scope.AdmittedAt.UnixNano(), ExpiresAtUnixNano: scope.ExpiresAt.UnixNano(),
	}, Assignment: assignment}
	if _, _, err := OpenMySQLStartReadbackDelivery(wire, scope.Replacement); err != nil {
		return nil, err
	}
	wire.Assignment = proto.CloneOf(assignment)
	return wire, nil
}

func OpenMySQLStartReadbackDelivery(
	wire *agentpb.BackingChangeMySQLStartReadbackDelivery,
	authenticated workexecution.Identity,
) (MySQLStartReadbackScope, *agentpb.BackingChangeAssignment, error) {
	var zero MySQLStartReadbackScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openMySQLStartReadbackScope(wire.GetScope(), authenticated)
	if err != nil {
		return zero, nil, err
	}
	assignment := wire.GetAssignment()
	bound, err := OpenBackingChangeAssignment(assignment, scope.Forward.Executor)
	if err != nil {
		return zero, nil, err
	}
	progress, final := bound.Cutover, assignment.GetVerifiedMysqlFinalData()
	if !workexecution.SameAssignment(bound.Attempt, scope.Forward) ||
		bound.Plan.Operation != backingchange.RestoreInstance ||
		bound.Plan.Mode != backingchange.Direct ||
		progress.Pending == nil ||
		*progress.Pending != scope.Intent.Grant ||
		len(progress.Receipts) != 3 ||
		progress.Receipts[2].Proof != scope.Intent.FinalDataProof ||
		bound.PendingGrantRevision != scope.Intent.GrantRevision ||
		final.GetAck().GetReceiptRevision() >= scope.Intent.GrantRevision {
		return zero, nil, invalidBackingChangeDelivery()
	}
	observation, err := DecodeMySQLFinalDataReport(final.GetReport())
	if err != nil || observation.Observation != scope.Intent.Candidate ||
		observation.ObservedAt.After(scope.DispatchAdmittedAt) {
		return zero, nil, invalidBackingChangeDelivery()
	}
	return scope, assignment, nil
}

func EncodeMySQLStartReadbackReport(wire *agentpb.BackingChangeMySQLStartReadbackScope,
	observation MySQLCandidateStartedWireObservation,
) (*agentpb.BackingChangeMySQLStartReadbackReport, error) {
	scope, err := openMySQLStartReadbackScope(wire, mysqlStartReadbackActor(wire))
	if err != nil || observation.Intent != scope.Intent || observation.DispatchRevision != scope.DispatchRevision {
		return nil, invalidBackingChangeDelivery()
	}
	report := &agentpb.BackingChangeMySQLStartReadbackReport{
		Scope:              proto.CloneOf(wire),
		StartedAtUnixNano:  observation.StartedAt.UnixNano(),
		Network:            observation.Network,
		EndpointId:         observation.EndpointID,
		Address:            observation.Address,
		ObservedAtUnixNano: observation.ObservedAt.UnixNano(),
	}
	if _, _, err := OpenMySQLStartReadbackReport(report, scope.Replacement); err != nil {
		return nil, err
	}
	return report, nil
}

func OpenMySQLStartReadbackReport(
	report *agentpb.BackingChangeMySQLStartReadbackReport,
	authenticated workexecution.Identity,
) (MySQLStartReadbackScope, MySQLCandidateStartedWireObservation, error) {
	var empty MySQLStartReadbackScope
	var noObservation MySQLCandidateStartedWireObservation
	if report == nil || RejectUnknown(report) != nil {
		return empty, noObservation, invalidBackingChangeDelivery()
	}
	scope, err := openMySQLStartReadbackScope(report.GetScope(), authenticated)
	started, observed := startReadbackInstant(
		report.GetStartedAtUnixNano(),
	), startReadbackInstant(
		report.GetObservedAtUnixNano(),
	)
	network, networkErr := networkname.New(strings.TrimPrefix(report.GetNetwork(), "gp_net_"))
	address, addressErr := netip.ParseAddr(report.GetAddress())
	if err != nil || !postgresRollbackWireInstant(started) || !postgresRollbackWireInstant(observed) ||
		started.Before(scope.DispatchAdmittedAt) || !started.Before(scope.Forward.Deadline) ||
		started.After(observed) || observed.Before(scope.AdmittedAt) || !observed.Before(scope.ExpiresAt) ||
		networkErr != nil || network != report.GetNetwork() || !backupCheckpointHexID(report.GetEndpointId()) ||
		addressErr != nil || !address.Is4() || !address.IsGlobalUnicast() || address.String() != report.GetAddress() {
		return empty, noObservation, invalidBackingChangeDelivery()
	}
	return scope, MySQLCandidateStartedWireObservation{Intent: scope.Intent, DispatchRevision: scope.DispatchRevision,
		StartedAt: started, ObservedAt: observed, Network: network, EndpointID: report.GetEndpointId(), Address: address.String()}, nil
}

// EncodeRecoveredMySQLCandidateStarted projects the checkpoint transcript
// without treating the replacement's observation as original execution.
func EncodeRecoveredMySQLCandidateStarted(report *agentpb.BackingChangeMySQLStartReadbackReport,
) (*agentpb.BackingChangeMySQLCandidateStartedReport, error) {
	_, observation, err := OpenMySQLStartReadbackReport(report, mysqlStartReadbackActor(report.GetScope()))
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLCandidateStartedReport{
		Intent: proto.CloneOf(report.GetScope().GetIntent()), DispatchRevision: observation.DispatchRevision,
		ObservedAt: timestamppb.New(observation.ObservedAt), StartedAt: timestamppb.New(observation.StartedAt),
		Network: observation.Network, EndpointId: observation.EndpointID, Address: observation.Address, Recovered: proto.CloneOf(report),
	}, nil
}

func ValidateMySQLStartReadbackAck(ack *agentpb.BackingChangeMySQLStartReadbackAck,
	expected *agentpb.BackingChangeMySQLStartReadbackReport, authenticated workexecution.Identity,
) error {
	if ack == nil || RejectUnknown(ack) != nil || expected != nil && !proto.Equal(expected, ack.GetAccepted()) {
		return invalidBackingChangeDelivery()
	}
	scope, _, err := OpenMySQLStartReadbackReport(ack.GetAccepted(), authenticated)
	if err != nil || ack.GetReceipt().GetReceiptRevision() <= scope.LeaseRevision {
		return invalidBackingChangeDelivery()
	}
	report, err := EncodeRecoveredMySQLCandidateStarted(ack.GetAccepted())
	if err != nil {
		return err
	}
	_, err = DecodeMySQLCandidateStartedAck(ack.GetReceipt(), report)
	return err
}

func ClearMySQLStartReadbackDelivery(wire *agentpb.BackingChangeMySQLStartReadbackDelivery) {
	if a := wire.GetAssignment(); a != nil {
		clear(a.GetRestoreArtifact())
		clear(a.GetRuntimeInput())
		clear(a.GetPriorRuntimeInput())
		clear(a.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
}

func openMySQLStartReadbackScope(
	wire *agentpb.BackingChangeMySQLStartReadbackScope,
	authenticated workexecution.Identity,
) (MySQLStartReadbackScope, error) {
	var zero MySQLStartReadbackScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	intent, err := DecodeMySQLCandidateStartRequest(wire.GetIntent())
	if err != nil || wire.GetIntent().GetAction() != MySQLCandidateStartAdmit {
		return zero, invalidBackingChangeDelivery()
	}
	attempt := wire.GetIntent().GetAttempt()
	forward, err := workexecution.DecodeAgentAttempt(attempt, rollbackEchoIdentity(attempt))
	if err != nil {
		return zero, err
	}
	started := startReadbackInstant(wire.GetForwardStartedAtUnixNano())
	forward.StartedAt = &started
	scope := MySQLStartReadbackScope{Forward: forward, Replacement: mysqlStartReadbackActor(wire), Intent: intent,
		DispatchRevision: wire.GetDispatchRevision(), DispatchAdmittedAt: startReadbackInstant(wire.GetDispatchAdmittedAtUnixNano()),
		LeaseRevision: wire.GetLeaseRevision(), AdmittedAt: startReadbackInstant(wire.GetAdmittedAtUnixNano()),
		ExpiresAt: startReadbackInstant(wire.GetExpiresAtUnixNano())}
	if !scope.valid(authenticated) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func startReadbackInstant(nanos int64) time.Time { return time.Unix(0, nanos).UTC() }

func mysqlStartReadbackActor(wire *agentpb.BackingChangeMySQLStartReadbackScope) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}

func (scope MySQLStartReadbackScope) valid(authenticated workexecution.Identity) bool {
	forward, replacement := scope.Forward, scope.Replacement
	return forward.Validate() == nil && forward.Direction == workexecution.Forward &&
		forward.Executor.Executor == workexecution.Agent &&
		forward.StartedAt != nil &&
		forward.FinishedAt == nil &&
		postgresRollbackWireInstant(*forward.StartedAt) &&
		replacement == authenticated &&
		replacement.Validate() == nil &&
		replacement.Executor == workexecution.Agent &&
		replacement.HostID == forward.Executor.HostID &&
		replacement.Generation > forward.Executor.Generation &&
		scope.Intent.GrantRevision > 0 &&
		scope.DispatchRevision > scope.Intent.GrantRevision &&
		scope.LeaseRevision > scope.DispatchRevision &&
		postgresRollbackWireInstant(scope.DispatchAdmittedAt) &&
		!scope.DispatchAdmittedAt.Before(*forward.StartedAt) &&
		scope.DispatchAdmittedAt.Before(forward.Deadline) &&
		postgresRollbackWireInstant(scope.AdmittedAt) &&
		!scope.AdmittedAt.Before(scope.DispatchAdmittedAt) &&
		postgresRollbackWireInstant(scope.ExpiresAt) &&
		scope.ExpiresAt.Equal(scope.AdmittedAt.Add(MySQLReplacementReadbackTTL))
}
