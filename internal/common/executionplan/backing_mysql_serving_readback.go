package executionplan

import (
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	MySQLReplacementReadbackTTL      = 2 * time.Minute
	MySQLServingReadbackExchangeKind = "backing_change_mysql_serving_readback"
)

type MySQLServingReadbackScope struct {
	Forward                workexecution.Attempt
	Replacement            workexecution.Identity
	LeaseRevision          int64
	AdmittedAt, ExpiresAt  time.Time
	ServingReceiptRevision int64
	ServingProof           workexecution.Input
}

// MySQLServingReadbackObservation contains values independently observed on
// the host after process replacement. The Controller hashes the retained
// transcript separately to obtain the expected value.
type MySQLServingReadbackObservation struct {
	Prepared                                  MySQLFinalDataObservation
	StartedAt                                 time.Time
	Network, EndpointID, Address, StableAlias string
	ServerVersion, ServerUUID                 string
	Source, Consumers                         workexecution.Input
	CertificateSHA256                         [sha256.Size]byte
}

func EncodeMySQLServingReadbackDelivery(scope MySQLServingReadbackScope, assignment *agentpb.BackingChangeAssignment,
) (*agentpb.BackingChangeMySQLServingReadbackDelivery, error) {
	if !scope.valid(scope.Replacement) {
		return nil, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeMySQLServingReadbackDelivery{Scope: &agentpb.BackingChangeMySQLServingReadbackScope{
		Forward: forward, ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(),
		ReplacementHostId: scope.Replacement.HostID, ReplacementAgentId: scope.Replacement.AgentID,
		ReplacementGeneration: scope.Replacement.Generation, LeaseRevision: scope.LeaseRevision,
		AdmittedAtUnixNano: scope.AdmittedAt.UnixNano(), ExpiresAtUnixNano: scope.ExpiresAt.UnixNano(),
		ServingReceiptRevision: scope.ServingReceiptRevision, ServingProof: managedEndpointWireReference(scope.ServingProof),
	}, Assignment: assignment}
	if _, _, err := OpenMySQLServingReadbackDelivery(wire, scope.Replacement); err != nil {
		return nil, err
	}
	wire.Assignment = proto.CloneOf(assignment)
	return wire, nil
}

func OpenMySQLServingReadbackDelivery(
	wire *agentpb.BackingChangeMySQLServingReadbackDelivery,
	authenticated workexecution.Identity,
) (MySQLServingReadbackScope, *agentpb.BackingChangeAssignment, error) {
	var zero MySQLServingReadbackScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openMySQLServingReadbackScope(wire.GetScope(), authenticated)
	if err != nil {
		return zero, nil, err
	}
	assignment := wire.GetAssignment()
	if _, err := expectedMySQLServingReadback(scope, assignment); err != nil {
		return zero, nil, err
	}
	return scope, assignment, nil
}

func EncodeMySQLServingReadbackReport(wire *agentpb.BackingChangeMySQLServingReadbackScope,
	observation MySQLServingReadbackObservation, at time.Time,
) (*agentpb.BackingChangeMySQLServingReadbackReport, error) {
	scope, err := openMySQLServingReadbackScope(wire, mysqlServingReadbackActor(wire))
	if err != nil || at.Before(scope.AdmittedAt) || !at.Before(scope.ExpiresAt) {
		return nil, invalidBackingChangeDelivery()
	}
	digest, err := observation.digest()
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLServingReadbackReport{Scope: proto.CloneOf(wire),
		ObservationSha256: digest[:], ObservedAtUnixNano: at.UnixNano()}, nil
}

func OpenMySQLServingReadbackReport(
	report *agentpb.BackingChangeMySQLServingReadbackReport,
	authenticated workexecution.Identity,
) (MySQLServingReadbackScope, time.Time, error) {
	if report == nil || RejectUnknown(report) != nil || !nonzeroMySQLDigest(report.GetObservationSha256()) {
		return MySQLServingReadbackScope{}, time.Time{}, invalidBackingChangeDelivery()
	}
	scope, err := openMySQLServingReadbackScope(report.GetScope(), authenticated)
	at := time.Unix(0, report.GetObservedAtUnixNano()).UTC()
	if err != nil || at.Before(scope.AdmittedAt) || !at.Before(scope.ExpiresAt) {
		return MySQLServingReadbackScope{}, time.Time{}, invalidBackingChangeDelivery()
	}
	return scope, at, nil
}

func VerifyMySQLServingReadbackReport(
	report *agentpb.BackingChangeMySQLServingReadbackReport,
	authenticated workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment,
) error {
	scope, _, err := OpenMySQLServingReadbackReport(report, authenticated)
	if err != nil {
		return err
	}
	expected, err := expectedMySQLServingReadback(scope, assignment)
	if err != nil {
		return err
	}
	if [sha256.Size]byte(report.GetObservationSha256()) != expected {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func ValidateMySQLServingReadbackAck(ack *agentpb.BackingChangeMySQLServingReadbackAck,
	expected *agentpb.BackingChangeMySQLServingReadbackReport, authenticated workexecution.Identity,
) error {
	if ack == nil || RejectUnknown(ack) != nil || expected != nil && !proto.Equal(expected, ack.GetAccepted()) {
		return invalidBackingChangeDelivery()
	}
	scope, _, err := OpenMySQLServingReadbackReport(ack.GetAccepted(), authenticated)
	if err != nil || ack.GetSettlementRevision() <= scope.LeaseRevision {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func ClearMySQLServingReadbackDelivery(wire *agentpb.BackingChangeMySQLServingReadbackDelivery) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
}

func expectedMySQLServingReadback(
	scope MySQLServingReadbackScope,
	assignment *agentpb.BackingChangeAssignment,
) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	bound, err := OpenBackingChangeAssignment(assignment, scope.Forward.Executor)
	if err != nil {
		return zero, err
	}
	if !workexecution.SameAssignment(bound.Attempt, scope.Forward) ||
		bound.Plan.Operation != backingchange.RestoreInstance ||
		bound.Plan.Mode != backingchange.Direct ||
		bound.Cutover.Pending != nil ||
		len(bound.Cutover.Receipts) != 6 ||
		bound.Cutover.Receipts[5].Proof != scope.ServingProof {
		return zero, invalidBackingChangeDelivery()
	}
	retained := assignment.GetVerifiedMysqlServing()
	serving, err := DecodeMySQLServingReport(retained.GetReport())
	if err != nil || retained.GetAck().GetReceiptRevision() != scope.ServingReceiptRevision ||
		serving.ObservedAt.Before(*scope.Forward.StartedAt) || serving.ObservedAt.After(scope.AdmittedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	endpoint, err := DecodeMySQLDirectEndpointReport(assignment.GetVerifiedMysqlEndpoint().GetReport())
	if err != nil {
		return zero, err
	}
	candidate := assignment.GetVerifiedMysqlFinalData().GetDelivery().GetCandidate()
	pin := candidate.GetCertificateSha256()
	if (serving.AccessProofRevision == 0 && len(pin) != 0) ||
		(serving.AccessProofRevision != 0 && !nonzeroMySQLDigest(pin)) {
		return zero, invalidBackingChangeDelivery()
	}
	start := endpoint.Started
	observation := MySQLServingReadbackObservation{Prepared: start.Intent.Candidate, StartedAt: start.StartedAt,
		Network: start.Network, EndpointID: start.EndpointID, Address: start.Address, StableAlias: endpoint.StableAlias,
		ServerVersion: serving.ServerVersion, ServerUUID: serving.ServerUUID, Source: serving.Source, Consumers: serving.Consumers}
	copy(observation.CertificateSHA256[:], pin)
	return observation.digest()
}

func (observation MySQLServingReadbackObservation) digest() ([sha256.Size]byte, error) {
	if observation.Prepared.Validate() != nil || observation.StartedAt.IsZero() || observation.Network == "" ||
		observation.EndpointID == "" || observation.Address == "" || observation.StableAlias == "" ||
		observation.Source.Validate() != nil || observation.Consumers.Validate() != nil ||
		observation.ServerUUID != observation.Prepared.Storage.ServerUUID ||
		mysql84protocol.ValidateObservedServerVersion(observation.ServerVersion) != nil {
		return [sha256.Size]byte{}, invalidBackingChangeDelivery()
	}
	observation.StartedAt = observation.StartedAt.UTC()
	payload, err := json.Marshal(observation)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(append([]byte("groundplane/mysql-serving-readback/v1\x00"), payload...)), nil
}

func openMySQLServingReadbackScope(
	wire *agentpb.BackingChangeMySQLServingReadbackScope,
	authenticated workexecution.Identity,
) (MySQLServingReadbackScope, error) {
	var zero MySQLServingReadbackScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(wire.GetForward(), rollbackEchoIdentity(wire.GetForward()))
	if err != nil {
		return zero, err
	}
	started := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &started
	scope := MySQLServingReadbackScope{
		Forward:       forward,
		Replacement:   mysqlServingReadbackActor(wire),
		LeaseRevision: wire.GetLeaseRevision(),
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
			UTC(),
		ExpiresAt:              time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
		ServingReceiptRevision: wire.GetServingReceiptRevision(),
		ServingProof:           managedEndpointInput(wire.GetServingProof()),
	}
	if !scope.valid(authenticated) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func mysqlServingReadbackActor(wire *agentpb.BackingChangeMySQLServingReadbackScope) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}

func (scope MySQLServingReadbackScope) valid(authenticated workexecution.Identity) bool {
	forward, replacement := scope.Forward, scope.Replacement
	return forward.Validate() == nil && forward.Direction == workexecution.Forward &&
		forward.Executor.Executor == workexecution.Agent &&
		forward.StartedAt != nil &&
		forward.FinishedAt == nil &&
		postgresRollbackWireInstant(*forward.StartedAt) &&
		forward.StartedAt.Before(forward.Deadline) &&
		replacement == authenticated &&
		replacement.Validate() == nil &&
		replacement.Executor == workexecution.Agent &&
		replacement.HostID == forward.Executor.HostID &&
		replacement.Generation > forward.Executor.Generation &&
		scope.ServingReceiptRevision > 0 &&
		scope.LeaseRevision > scope.ServingReceiptRevision &&
		scope.ServingProof.Validate() == nil &&
		postgresRollbackWireInstant(scope.AdmittedAt) &&
		postgresRollbackWireInstant(scope.ExpiresAt) &&
		!scope.AdmittedAt.Before(*forward.StartedAt) &&
		scope.ExpiresAt.Equal(scope.AdmittedAt.Add(MySQLReplacementReadbackTTL))
}
