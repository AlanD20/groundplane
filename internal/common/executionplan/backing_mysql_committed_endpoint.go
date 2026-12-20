package executionplan

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func validateMySQLCommittedEndpoint(assignment *agentpb.BackingChangeAssignment, cutover backingchange.Cutover,
	started *BoundMySQLStartedAssignment,
) error {
	retained := assignment.GetVerifiedMysqlEndpoint()
	required := started != nil && len(cutover.Receipts) >= 5
	if required != (retained != nil) {
		return invalidBackingChangeDelivery()
	}
	if retained == nil {
		return nil
	}
	report, ack := retained.GetReport(), retained.GetAck()
	if !proto.Equal(report.GetStarted(), assignment.GetVerifiedMysqlStarted().GetReport()) ||
		report.GetGrantRevision() <= started.ReceiptRevision ||
		cutover.Pending != nil && assignment.GetPendingGrantRevision() <= ack.GetReceiptRevision() {
		return invalidBackingChangeDelivery()
	}
	receipt, err := DecodeMySQLDirectEndpointAck(ack, report)
	if err != nil || receipt != cutover.Receipts[4] || receipt.Effect.After != started.Receipt.Proof {
		return invalidBackingChangeDelivery()
	}
	return nil
}
