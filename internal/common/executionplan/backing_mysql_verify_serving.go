package executionplan

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const MySQLServingExchangeKind = "backing_change_mysql_serving"

func validateMySQLCommittedServing(assignment *agentpb.BackingChangeAssignment, plan backingchange.Plan,
	cutover backingchange.Cutover, started *BoundMySQLStartedAssignment,
) error {
	retained := assignment.GetVerifiedMysqlServing()
	if (started != nil && len(cutover.Receipts) == 6) != (retained != nil) {
		return invalidBackingChangeDelivery()
	}
	if retained == nil {
		return nil
	}
	report := retained.GetReport()
	observed, err := DecodeMySQLServingReport(report)
	endpoint := assignment.GetVerifiedMysqlEndpoint()
	if err != nil || endpoint == nil || !proto.Equal(assignment.GetAttempt(), report.GetGrant().GetAttempt()) ||
		observed.GrantRevision <= endpoint.GetAck().GetReceiptRevision() ||
		observed.ObservedAt.Before(endpoint.GetReport().GetObservedAt().AsTime()) ||
		observed.ServerUUID != started.Observation.Intent.Candidate.Storage.ServerUUID ||
		plan.RestoreArtifact == nil || observed.Source != *plan.RestoreArtifact || observed.Consumers != plan.Consumers {
		return invalidBackingChangeDelivery()
	}
	receipt, err := DecodeMySQLServingAck(retained.GetAck(), report)
	if err != nil || receipt != cutover.Receipts[5] {
		return invalidBackingChangeDelivery()
	}
	return nil
}

type MySQLServingWireObservation struct {
	Grant               backingchange.Effect
	GrantRevision       int64
	ObservedAt          time.Time
	ServerVersion       string
	ServerUUID          string
	Source              workexecution.Input
	Consumers           workexecution.Input
	AccessProofRevision int64
}

func EncodeMySQLServingReport(
	attempt workexecution.Attempt,
	observation MySQLServingWireObservation,
) (*agentpb.BackingChangeMySQLServingReport, error) {
	return encodeMySQLServingReport(attempt, observation, nil)
}

func encodeMySQLServingReport(attempt workexecution.Attempt, observation MySQLServingWireObservation,
	recovered *agentpb.BackingChangeMySQLVerifyServingReadbackScope,
) (*agentpb.BackingChangeMySQLServingReport, error) {
	grant, err := EncodeBackingChangeEffectGrant(attempt, observation.Grant, observation.GrantRevision, false)
	if err != nil {
		return nil, err
	}
	source, err := hex.DecodeString(observation.Source.SHA256)
	if err != nil {
		return nil, invalidBackingChangeDelivery()
	}
	consumers, err := hex.DecodeString(observation.Consumers.SHA256)
	if err != nil {
		return nil, invalidBackingChangeDelivery()
	}
	report := &agentpb.BackingChangeMySQLServingReport{
		Grant:               grant,
		ObservedAt:          timestamppb.New(observation.ObservedAt),
		ServerVersion:       observation.ServerVersion,
		ServerUuid:          observation.ServerUUID,
		Source:              &agentpb.WorkInputReference{InputId: observation.Source.ID, Sha256: source},
		Consumers:           &agentpb.WorkInputReference{InputId: observation.Consumers.ID, Sha256: consumers},
		AccessProofRevision: observation.AccessProofRevision,
		Recovered:           proto.CloneOf(recovered),
	}
	if _, err := DecodeMySQLServingReport(report); err != nil {
		return nil, err
	}
	return report, nil
}

func DecodeMySQLServingReport(report *agentpb.BackingChangeMySQLServingReport) (MySQLServingWireObservation, error) {
	var zero MySQLServingWireObservation
	grant := report.GetGrant()
	wire := grant.GetAttempt()
	accessRevision := report.GetAccessProofRevision()
	if wire == nil || RejectUnknown(report) != nil || grant.GetReplay() || grant.GetGrantRevision() <= 0 ||
		accessRevision != 0 && accessRevision <= grant.GetGrantRevision() ||
		len(grant.GetEffect()) == 0 || len(grant.GetEffect()) > maximumBackingChangeEffectBytes ||
		report.GetObservedAt().
			CheckValid() !=
			nil || report.GetServerVersion() != strings.TrimSpace(report.GetServerVersion()) ||
		mysql84protocol.ValidateObservedServerVersion(report.GetServerVersion()) != nil ||
		!mysql84protocol.ValidInstanceUUID(report.GetServerUuid()) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire, workexecution.Identity{Executor: workexecution.Agent,
		HostID: wire.GetHostId(), AgentID: wire.GetAgentId(), Generation: wire.GetExecutorGeneration()})
	at := report.GetObservedAt().AsTime()
	if err != nil || attempt.Direction != workexecution.Forward || at.Before(attempt.AssignedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	var effect backingchange.Effect
	if json.Unmarshal(grant.GetEffect(), &effect) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, err := json.Marshal(effect)
	if err != nil || !bytes.Equal(grant.GetEffect(), canonical) || effect.Plan != attempt.Input ||
		effect.Step != backingchange.VerifyServing || effect.Sequence != 6 || effect.After.Validate() != nil ||
		effect.Target.Runtime.Validate() != nil || effect.Target.VolumeID == "" || effect.EndpointEpoch != 0 ||
		effect.FinalCommit != (workexecution.Input{}) || effect.CandidateInput != (workexecution.Input{}) {
		return zero, invalidBackingChangeDelivery()
	}
	source := workexecution.Input{
		ID:     report.GetSource().GetInputId(),
		SHA256: hex.EncodeToString(report.GetSource().GetSha256()),
	}
	consumers := workexecution.Input{
		ID:     report.GetConsumers().GetInputId(),
		SHA256: hex.EncodeToString(report.GetConsumers().GetSha256()),
	}
	if source.Validate() != nil || consumers.Validate() != nil {
		return zero, invalidBackingChangeDelivery()
	}
	if recovered := report.GetRecovered(); recovered != nil {
		scope, endpoint, err := openMySQLVerifyServingReadbackScope(
			recovered,
			mysqlVerifyServingReadbackActor(recovered),
		)
		if err != nil || !workexecution.SameAssignment(attempt, scope.Forward) || effect != scope.Grant ||
			grant.GetGrantRevision() != scope.GrantRevision || at.Before(scope.AdmittedAt) || !at.Before(scope.ExpiresAt) ||
			report.GetServerUuid() != endpoint.Started.Intent.Candidate.Storage.ServerUUID ||
			accessRevision > 0 && accessRevision <= scope.LeaseRevision {
			return zero, invalidBackingChangeDelivery()
		}
	} else if !at.Before(attempt.Deadline) {
		return zero, invalidBackingChangeDelivery()
	}
	return MySQLServingWireObservation{Grant: effect, GrantRevision: grant.GetGrantRevision(), ObservedAt: at,
		ServerVersion: report.GetServerVersion(), ServerUUID: report.GetServerUuid(), Source: source, Consumers: consumers,
		AccessProofRevision: accessRevision}, nil
}

func MySQLServingReportRoute(report *agentpb.BackingChangeMySQLServingReport) (string, error) {
	if _, err := DecodeMySQLServingReport(report); err != nil {
		return "", err
	}
	digest, err := mySQLFenceMessageDigest(report)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), nil
}

func EncodeMySQLServingAck(
	report *agentpb.BackingChangeMySQLServingReport,
	receipt backingchange.Receipt,
	revision int64,
) (
	*agentpb.BackingChangeMySQLServingAck, error,
) {
	digest, err := mySQLFenceMessageDigest(report)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	ack := &agentpb.BackingChangeMySQLServingAck{Attempt: proto.CloneOf(report.GetGrant().GetAttempt()),
		ReportSha256: digest[:], ReceiptRevision: revision, Receipt: raw}
	if _, err := DecodeMySQLServingAck(ack, report); err != nil {
		return nil, err
	}
	return ack, nil
}

func MySQLServingAckRoute(ack *agentpb.BackingChangeMySQLServingAck) (string, error) {
	if ack.GetAttempt() == nil || RejectUnknown(ack) != nil || !nonzeroMySQLDigest(ack.GetReportSha256()) ||
		ack.GetReceiptRevision() <= 0 || len(ack.GetReceipt()) == 0 || len(ack.GetReceipt()) > maximumMySQLFenceReceiptBytes {
		return "", invalidBackingChangeDelivery()
	}
	return hex.EncodeToString(ack.GetReportSha256()), nil
}

func DecodeMySQLServingAck(ack *agentpb.BackingChangeMySQLServingAck, report *agentpb.BackingChangeMySQLServingReport) (
	backingchange.Receipt, error,
) {
	var zero backingchange.Receipt
	observed, err := DecodeMySQLServingReport(report)
	if err != nil || !proto.Equal(ack.GetAttempt(), report.GetGrant().GetAttempt()) ||
		ack.GetReceiptRevision() <= max(observed.GrantRevision, observed.AccessProofRevision) {
		return zero, invalidBackingChangeDelivery()
	}
	route, err := MySQLServingAckRoute(ack)
	expected, digestErr := MySQLServingReportRoute(report)
	if err != nil || digestErr != nil || route != expected {
		return zero, invalidBackingChangeDelivery()
	}
	var receipt backingchange.Receipt
	if json.Unmarshal(ack.GetReceipt(), &receipt) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, err := json.Marshal(receipt)
	if err != nil || !bytes.Equal(ack.GetReceipt(), canonical) || receipt.Effect != observed.Grant ||
		receipt.Observed != observed.Grant.Target || receipt.Proof.Validate() != nil ||
		receipt.FinalCommit != (workexecution.Input{}) || receipt.ObservedEndpointEpoch != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	return receipt, nil
}
