package executionplan

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const MySQLDirectEndpointExchangeKind = "backing_change_mysql_direct_endpoint"

type MySQLDirectEndpointWireObservation struct {
	Grant         backingchange.Effect
	GrantRevision int64
	ObservedAt    time.Time
	StableAlias   string
	Started       MySQLCandidateStartedWireObservation
}

func EncodeMySQLDirectEndpointReport(
	started *agentpb.BackingChangeMySQLCandidateStartedReport,
	grant backingchange.Effect,
	revision int64,
	at time.Time,
	alias string,
) (*agentpb.BackingChangeMySQLDirectEndpointReport, error) {
	return encodeMySQLDirectEndpointReport(started, grant, revision, at, alias, nil)
}

func encodeMySQLDirectEndpointReport(
	started *agentpb.BackingChangeMySQLCandidateStartedReport,
	grant backingchange.Effect,
	revision int64,
	at time.Time,
	alias string,
	recovery *agentpb.BackingChangeMySQLEndpointReadbackReport,
) (*agentpb.BackingChangeMySQLDirectEndpointReport, error) {
	digest, err := mySQLFinalDataEffectSHA(grant)
	if err != nil {
		return nil, err
	}
	proof, err := hex.DecodeString(grant.After.SHA256)
	if err != nil {
		return nil, invalidBackingChangeDelivery()
	}
	report := &agentpb.BackingChangeMySQLDirectEndpointReport{
		Started: proto.CloneOf(
			started,
		), StartedProof: &agentpb.WorkInputReference{InputId: grant.After.ID, Sha256: proof},
		GrantRevision: revision, EffectSha256: digest[:], ObservedAt: timestamppb.New(at), StableAlias: alias, Recovered: proto.CloneOf(recovery),
	}
	opened, err := DecodeMySQLDirectEndpointReport(report)
	if err != nil || opened.Grant != grant {
		return nil, invalidBackingChangeDelivery()
	}
	return report, nil
}

func DecodeMySQLDirectEndpointReport(
	report *agentpb.BackingChangeMySQLDirectEndpointReport,
) (MySQLDirectEndpointWireObservation, error) {
	var zero MySQLDirectEndpointWireObservation
	started, err := DecodeMySQLCandidateStartedReport(report.GetStarted())
	if err != nil || RejectUnknown(report) != nil || report.GetGrantRevision() <= started.DispatchRevision ||
		report.GetObservedAt().CheckValid() != nil || !nonzeroMySQLDigest(report.GetStartedProof().GetSha256()) ||
		!nonzeroMySQLDigest(
			report.GetEffectSha256(),
		) || report.GetStableAlias() == "" || len(report.GetStableAlias()) > 253 {
		return zero, invalidBackingChangeDelivery()
	}
	at := report.GetObservedAt().AsTime()
	if at.Before(started.ObservedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	proof := workexecution.Input{
		ID:     report.GetStartedProof().GetInputId(),
		SHA256: hex.EncodeToString(report.GetStartedProof().GetSha256()),
	}
	if proof.Validate() != nil {
		return zero, invalidBackingChangeDelivery()
	}
	enable := started.Intent.Grant
	grant := backingchange.Effect{
		Plan:     enable.Plan,
		Sequence: 5,
		Step:     backingchange.SwitchEndpoint,
		Target:   enable.Target,
		After:    proof,
	}
	digest, err := mySQLFinalDataEffectSHA(grant)
	if err != nil || !bytes.Equal(digest[:], report.GetEffectSha256()) {
		return zero, invalidBackingChangeDelivery()
	}
	if recovery := report.GetRecovered(); recovery != nil {
		_, readback, err := OpenMySQLEndpointReadbackReport(recovery, mysqlEndpointReadbackActor(recovery.GetScope()))
		if err != nil || !proto.Equal(recovery.GetScope().GetStarted().GetReport(), report.GetStarted()) ||
			readback.Grant != grant || readback.GrantRevision != report.GetGrantRevision() ||
			!readback.ObservedAt.Equal(at) || readback.StableAlias != report.GetStableAlias() {
			return zero, invalidBackingChangeDelivery()
		}
	} else if !at.Before(report.GetStarted().GetIntent().GetAttempt().GetDeadline().AsTime()) {
		return zero, invalidBackingChangeDelivery()
	}
	return MySQLDirectEndpointWireObservation{Grant: grant, GrantRevision: report.GetGrantRevision(),
		ObservedAt: at, StableAlias: report.GetStableAlias(), Started: started}, nil
}

func MySQLDirectEndpointReportRoute(report *agentpb.BackingChangeMySQLDirectEndpointReport) (string, error) {
	if report.GetRecovered() != nil {
		return "", invalidBackingChangeDelivery()
	}
	if _, err := DecodeMySQLDirectEndpointReport(report); err != nil {
		return "", err
	}
	digest, err := mySQLFenceMessageDigest(report)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), nil
}

func EncodeMySQLDirectEndpointAck(
	report *agentpb.BackingChangeMySQLDirectEndpointReport,
	receipt backingchange.Receipt,
	revision int64,
) (
	*agentpb.BackingChangeMySQLDirectEndpointAck, error,
) {
	digest, err := mySQLFenceMessageDigest(report)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	ack := &agentpb.BackingChangeMySQLDirectEndpointAck{
		Attempt:         proto.CloneOf(report.GetStarted().GetIntent().GetAttempt()),
		ReportSha256:    digest[:],
		ReceiptRevision: revision,
		Receipt:         raw,
	}
	if _, err := DecodeMySQLDirectEndpointAck(ack, report); err != nil {
		return nil, err
	}
	return ack, nil
}

func MySQLDirectEndpointAckRoute(ack *agentpb.BackingChangeMySQLDirectEndpointAck) (string, error) {
	if ack.GetAttempt() == nil || RejectUnknown(ack) != nil || !nonzeroMySQLDigest(ack.GetReportSha256()) ||
		ack.GetReceiptRevision() <= 0 || len(ack.GetReceipt()) == 0 || len(ack.GetReceipt()) > maximumMySQLFenceReceiptBytes {
		return "", invalidBackingChangeDelivery()
	}
	return hex.EncodeToString(ack.GetReportSha256()), nil
}

func DecodeMySQLDirectEndpointAck(
	ack *agentpb.BackingChangeMySQLDirectEndpointAck,
	report *agentpb.BackingChangeMySQLDirectEndpointReport,
) (
	backingchange.Receipt, error,
) {
	var zero backingchange.Receipt
	observed, err := DecodeMySQLDirectEndpointReport(report)
	if err != nil || !proto.Equal(ack.GetAttempt(), report.GetStarted().GetIntent().GetAttempt()) ||
		ack.GetReceiptRevision() <= observed.GrantRevision {
		return zero, invalidBackingChangeDelivery()
	}
	_, err = MySQLDirectEndpointAckRoute(ack)
	digest, digestErr := mySQLFenceMessageDigest(report)
	if err != nil || digestErr != nil || !bytes.Equal(ack.GetReportSha256(), digest[:]) {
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
