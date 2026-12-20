package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const PostgresReplicationSeedExchangeKind = "backing_change_postgres_replication_seed_receipt"
const maximumPostgresReplicationSeedReceiptBytes = 8192

type PostgresReplicationSeedAcknowledgment struct {
	ReceiptRevision int64
	Evidence        workexecution.Input
	RecordedAt      time.Time
}

func EncodePostgresReplicationSeedReport(attempt workexecution.Attempt, verifyCandidateRevision int64,
	receipt backingchange.PostgresReplicationSeedReceipt,
) (*agentpb.BackingChangePostgresReplicationSeedReport, error) {
	if attempt.StartedAt == nil || receipt.Launch.ObservedAt.Before(*attempt.StartedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	report := &agentpb.BackingChangePostgresReplicationSeedReport{
		Attempt:                 identity,
		VerifyCandidateRevision: verifyCandidateRevision,
		Receipt:                 data,
	}
	if _, _, err := DecodePostgresReplicationSeedReport(report, attempt.Executor); err != nil {
		return nil, err
	}
	return report, nil
}

func DecodePostgresReplicationSeedReport(
	report *agentpb.BackingChangePostgresReplicationSeedReport,
	identity workexecution.Identity,
) (workexecution.Attempt, backingchange.PostgresReplicationSeedReceipt, error) {
	var receipt backingchange.PostgresReplicationSeedReceipt
	attempt, err := workexecution.DecodeAgentAttempt(report.GetAttempt(), identity)
	if err != nil || RejectUnknown(report) != nil || attempt.Direction != workexecution.Forward ||
		report.GetVerifyCandidateRevision() <= 0 || len(report.GetReceipt()) == 0 || len(report.GetReceipt()) > maximumPostgresReplicationSeedReceiptBytes ||
		json.Unmarshal(report.GetReceipt(), &receipt) != nil || receipt.ValidateShape(attempt.ID) != nil ||
		receipt.Launch.SlotReceiptRevision <= report.GetVerifyCandidateRevision() || receipt.Launch.ObservedAt.Before(attempt.AssignedAt) ||
		!receipt.ObservedAt.Before(attempt.Deadline) {
		return workexecution.Attempt{}, backingchange.PostgresReplicationSeedReceipt{}, invalidBackingChangeDelivery()
	}
	canonical, err := json.Marshal(receipt)
	if err != nil || !bytes.Equal(canonical, report.GetReceipt()) {
		return workexecution.Attempt{}, backingchange.PostgresReplicationSeedReceipt{}, invalidBackingChangeDelivery()
	}
	return attempt, receipt, nil
}

func PostgresReplicationSeedReportRoute(report *agentpb.BackingChangePostgresReplicationSeedReport) (string, error) {
	if _, _, err := DecodePostgresReplicationSeedReport(report, rollbackEchoIdentity(report.GetAttempt())); err != nil {
		return "", err
	}
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(report)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]), nil
}

func EncodePostgresReplicationSeedAck(
	report *agentpb.BackingChangePostgresReplicationSeedReport,
	accepted PostgresReplicationSeedAcknowledgment,
) (*agentpb.BackingChangePostgresReplicationSeedAck, error) {
	route, err := PostgresReplicationSeedReportRoute(report)
	if err != nil {
		return nil, err
	}
	digest, _ := hex.DecodeString(route)
	ack := &agentpb.BackingChangePostgresReplicationSeedAck{
		Attempt:         proto.CloneOf(report.GetAttempt()),
		ReportSha256:    digest,
		ReceiptRevision: accepted.ReceiptRevision,
		Evidence:        managedEndpointWireReference(accepted.Evidence),
		RecordedAt:      timestamppb.New(accepted.RecordedAt),
	}
	if _, err := OpenPostgresReplicationSeedAck(ack, report); err != nil {
		return nil, err
	}
	return ack, nil
}

func PostgresReplicationSeedAckRoute(ack *agentpb.BackingChangePostgresReplicationSeedAck) (string, error) {
	if ack.GetAttempt() == nil || RejectUnknown(ack) != nil || len(ack.GetReportSha256()) != sha256.Size ||
		bytes.Equal(ack.GetReportSha256(), make([]byte, sha256.Size)) || ack.GetReceiptRevision() <= 0 ||
		managedEndpointInput(ack.GetEvidence()).Validate() != nil || ack.GetRecordedAt().CheckValid() != nil {
		return "", invalidBackingChangeDelivery()
	}
	return hex.EncodeToString(ack.GetReportSha256()), nil
}

func OpenPostgresReplicationSeedAck(ack *agentpb.BackingChangePostgresReplicationSeedAck,
	report *agentpb.BackingChangePostgresReplicationSeedReport,
) (PostgresReplicationSeedAcknowledgment, error) {
	var zero PostgresReplicationSeedAcknowledgment
	attempt, receipt, err := DecodePostgresReplicationSeedReport(report, rollbackEchoIdentity(report.GetAttempt()))
	if err != nil || !proto.Equal(ack.GetAttempt(), report.GetAttempt()) {
		return zero, invalidBackingChangeDelivery()
	}
	expected, err := PostgresReplicationSeedReportRoute(report)
	actual, routeErr := PostgresReplicationSeedAckRoute(ack)
	evidence := managedEndpointInput(ack.GetEvidence())
	at := ack.GetRecordedAt().AsTime()
	if err != nil || routeErr != nil || expected != actual || ack.GetReceiptRevision() <= receipt.LaunchRevision ||
		evidence.ID != receipt.Launch.CandidateInput.ID || at.Before(receipt.ObservedAt) || !at.Before(attempt.Deadline) {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationSeedAcknowledgment{
		ReceiptRevision: ack.GetReceiptRevision(),
		Evidence:        evidence,
		RecordedAt:      at,
	}, nil
}
