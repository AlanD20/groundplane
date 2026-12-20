package executionplan

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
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

const MySQLCandidateStartedExchangeKind = "backing_change_mysql_candidate_started"

type MySQLCandidateStartedWireObservation struct {
	Intent           MySQLCandidateStartWireIntent
	DispatchRevision int64
	ObservedAt       time.Time
	StartedAt        time.Time
	Network          string
	EndpointID       string
	Address          string
}

func EncodeMySQLCandidateStartedReport(attempt workexecution.Attempt, observed MySQLCandidateStartedWireObservation) (
	*agentpb.BackingChangeMySQLCandidateStartedReport, error,
) {
	intent, err := EncodeMySQLCandidateStartRequest(attempt, MySQLCandidateStartAdmit, observed.Intent)
	if err != nil {
		return nil, err
	}
	report := &agentpb.BackingChangeMySQLCandidateStartedReport{
		Intent: intent, DispatchRevision: observed.DispatchRevision, ObservedAt: timestamppb.New(observed.ObservedAt),
		StartedAt: timestamppb.New(
			observed.StartedAt,
		), Network: observed.Network, EndpointId: observed.EndpointID, Address: observed.Address,
	}
	if _, err := DecodeMySQLCandidateStartedReport(report); err != nil {
		return nil, err
	}
	return report, nil
}

func DecodeMySQLCandidateStartedReport(
	report *agentpb.BackingChangeMySQLCandidateStartedReport,
) (MySQLCandidateStartedWireObservation, error) {
	var zero MySQLCandidateStartedWireObservation
	intent := report.GetIntent()
	prepared, err := DecodeMySQLCandidateStartRequest(intent)
	if err != nil || RejectUnknown(report) != nil || intent.GetAction() != MySQLCandidateStartAdmit ||
		report.GetDispatchRevision() <= intent.GetGrantRevision() || report.GetObservedAt().CheckValid() != nil ||
		report.GetStartedAt().CheckValid() != nil || intent.GetAttempt().GetDeadline().CheckValid() != nil ||
		intent.GetAttempt().GetAssignedAt().CheckValid() != nil {
		return zero, invalidBackingChangeDelivery()
	}
	observed, started := report.GetObservedAt().AsTime(), report.GetStartedAt().AsTime()
	if recovery := report.GetRecovered(); recovery != nil {
		scope, readback, err := OpenMySQLStartReadbackReport(recovery, mysqlStartReadbackActor(recovery.GetScope()))
		if err != nil || !proto.Equal(recovery.GetScope().GetIntent(), intent) ||
			readback.Intent != prepared || report.GetDispatchRevision() != scope.DispatchRevision ||
			!readback.StartedAt.Equal(started) || !readback.ObservedAt.Equal(observed) ||
			readback.Network != report.GetNetwork() || readback.EndpointID != report.GetEndpointId() ||
			readback.Address != report.GetAddress() {
			return zero, invalidBackingChangeDelivery()
		}
		return readback, nil
	}
	network, err := networkname.New(strings.TrimPrefix(report.GetNetwork(), "gp_net_"))
	address, addressErr := netip.ParseAddr(report.GetAddress())
	if started.IsZero() || started.Before(intent.GetAttempt().GetAssignedAt().AsTime()) || started.After(observed) ||
		!observed.Before(intent.GetAttempt().GetDeadline().AsTime()) || err != nil || network != report.GetNetwork() ||
		!backupCheckpointHexID(
			report.GetEndpointId(),
		) || addressErr != nil || !address.Is4() || !address.IsGlobalUnicast() ||
		address.String() != report.GetAddress() {
		return zero, invalidBackingChangeDelivery()
	}
	return MySQLCandidateStartedWireObservation{Intent: prepared, DispatchRevision: report.GetDispatchRevision(),
		ObservedAt: observed, StartedAt: started, Network: network, EndpointID: report.GetEndpointId(), Address: address.String()}, nil
}

func MySQLCandidateStartedReportRoute(report *agentpb.BackingChangeMySQLCandidateStartedReport) (string, error) {
	if report.GetRecovered() != nil {
		return "", invalidBackingChangeDelivery()
	}
	if _, err := DecodeMySQLCandidateStartedReport(report); err != nil {
		return "", err
	}
	digest, err := mySQLFenceMessageDigest(report)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), nil
}

func EncodeMySQLCandidateStartedAck(
	report *agentpb.BackingChangeMySQLCandidateStartedReport,
	receipt backingchange.Receipt,
	revision int64,
) (
	*agentpb.BackingChangeMySQLCandidateStartedAck, error,
) {
	digest, err := mySQLFenceMessageDigest(report)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	ack := &agentpb.BackingChangeMySQLCandidateStartedAck{
		Attempt: proto.CloneOf(
			report.GetIntent().GetAttempt(),
		), ReportSha256: digest[:], ReceiptRevision: revision, Receipt: raw,
	}
	if _, err := DecodeMySQLCandidateStartedAck(ack, report); err != nil {
		return nil, err
	}
	return ack, nil
}

func MySQLCandidateStartedAckRoute(ack *agentpb.BackingChangeMySQLCandidateStartedAck) (string, error) {
	if ack.GetAttempt() == nil || RejectUnknown(ack) != nil || !nonzeroMySQLDigest(ack.GetReportSha256()) ||
		ack.GetReceiptRevision() <= 0 || len(ack.GetReceipt()) == 0 || len(ack.GetReceipt()) > maximumMySQLFenceReceiptBytes {
		return "", invalidBackingChangeDelivery()
	}
	return hex.EncodeToString(ack.GetReportSha256()), nil
}

// DecodeMySQLCandidateStartedAck only accepts the native receipt for the
// exact reported observation. It conveys no permission to start Docker.
func DecodeMySQLCandidateStartedAck(
	ack *agentpb.BackingChangeMySQLCandidateStartedAck,
	report *agentpb.BackingChangeMySQLCandidateStartedReport,
) (
	backingchange.Receipt, error,
) {
	var zero backingchange.Receipt
	observed, err := DecodeMySQLCandidateStartedReport(report)
	if err != nil || !proto.Equal(ack.GetAttempt(), report.GetIntent().GetAttempt()) ||
		ack.GetReceiptRevision() <= observed.DispatchRevision {
		return zero, invalidBackingChangeDelivery()
	}
	_, err = MySQLCandidateStartedAckRoute(ack)
	digest, digestErr := mySQLFenceMessageDigest(report)
	if err != nil || digestErr != nil || !bytes.Equal(ack.GetReportSha256(), digest[:]) {
		return zero, invalidBackingChangeDelivery()
	}
	var receipt backingchange.Receipt
	if json.Unmarshal(ack.GetReceipt(), &receipt) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, err := json.Marshal(receipt)
	if err != nil || !bytes.Equal(ack.GetReceipt(), canonical) || receipt.Effect != observed.Intent.Grant ||
		receipt.Observed != observed.Intent.Grant.Target || receipt.Proof.Validate() != nil ||
		receipt.FinalCommit != (workexecution.Input{}) || receipt.ObservedEndpointEpoch != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	return receipt, nil
}
