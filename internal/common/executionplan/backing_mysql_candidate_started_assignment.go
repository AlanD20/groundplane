package executionplan

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type BoundMySQLStartedAssignment struct {
	Observation     MySQLCandidateStartedWireObservation
	Receipt         backingchange.Receipt
	ReceiptRevision int64
}

func openMySQLStartedAssignment(assignment *agentpb.BackingChangeAssignment, cutover backingchange.Cutover,
	mysql bool,
) (*BoundMySQLStartedAssignment, error) {
	retained := assignment.GetVerifiedMysqlStarted()
	required := mysql && len(cutover.Receipts) >= 4
	if required != (retained != nil) {
		return nil, invalidBackingChangeDelivery()
	}
	if retained == nil {
		return nil, nil
	}
	report, ack := retained.GetReport(), retained.GetAck()
	started, err := DecodeMySQLCandidateStartedReport(report)
	if err != nil || !proto.Equal(assignment.GetAttempt(), report.GetIntent().GetAttempt()) {
		return nil, invalidBackingChangeDelivery()
	}
	receipt, err := DecodeMySQLCandidateStartedAck(ack, report)
	if err != nil || receipt != cutover.Receipts[3] || started.Intent.FinalDataProof != cutover.Receipts[2].Proof {
		return nil, invalidBackingChangeDelivery()
	}
	final := assignment.GetVerifiedMysqlFinalData()
	frozen, err := DecodeMySQLFinalDataReport(final.GetReport())
	if err != nil || started.Intent.Candidate != frozen.Observation ||
		started.StartedAt.Before(
			frozen.ObservedAt,
		) || started.Intent.GrantRevision <= final.GetAck().GetReceiptRevision() ||
		cutover.Pending != nil && assignment.GetPendingGrantRevision() <= ack.GetReceiptRevision() {
		return nil, invalidBackingChangeDelivery()
	}
	return &BoundMySQLStartedAssignment{
		Observation:     started,
		Receipt:         receipt,
		ReceiptRevision: ack.GetReceiptRevision(),
	}, nil
}
