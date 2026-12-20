package executionplan

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLDirectEndpointAckRequiresExactReadbackReport(t *testing.T) {
	assignment, cutover := mySQLStartedAssignmentFixture(t)
	started := assignment.GetVerifiedMysqlStarted().GetReport()
	enabled := cutover.Receipts[3]
	grant := backingchange.Effect{Plan: enabled.Effect.Plan, Sequence: 5, Step: backingchange.SwitchEndpoint,
		After: enabled.Proof, Target: enabled.Observed}
	revision := assignment.GetVerifiedMysqlStarted().GetAck().GetReceiptRevision() + 1
	report, err := EncodeMySQLDirectEndpointReport(
		started,
		grant,
		revision,
		started.GetObservedAt().AsTime(),
		"reviewed-db-alias",
	)
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.Receipt{Effect: grant, Observed: grant.Target,
		Proof: workexecution.Input{ID: grant.Plan.ID, SHA256: strings.Repeat("b", 64)}}
	ack, err := EncodeMySQLDirectEndpointAck(report, receipt, revision+1)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeMySQLDirectEndpointAck(ack, report); err != nil || got != receipt {
		t.Fatalf("correct report and acknowledgement did not round-trip: %+v %v", got, err)
	}
	startEvidence, err := openMySQLStartedAssignment(assignment, cutover, true)
	if err != nil {
		t.Fatal(err)
	}
	resumed := cutover
	resumed.Receipts = append(resumed.Receipts, receipt)
	if err := validateMySQLCommittedEndpoint(assignment, resumed, startEvidence); err == nil {
		t.Fatal("resumed cutover lost its endpoint evidence without being rejected")
	}
	assignment.VerifiedMysqlEndpoint = &agentpb.BackingChangeMySQLCommittedEndpoint{Report: report, Ack: ack}
	if err := validateMySQLCommittedEndpoint(assignment, resumed, startEvidence); err != nil {
		t.Fatalf("the exact committed endpoint could not resume: %v", err)
	}
	for _, alter := range []func(*agentpb.BackingChangeMySQLDirectEndpointReport){
		func(value *agentpb.BackingChangeMySQLDirectEndpointReport) { value.StableAlias = "different-db-alias" },
		func(value *agentpb.BackingChangeMySQLDirectEndpointReport) { value.Started.Address = "10.1.1.3" },
		func(value *agentpb.BackingChangeMySQLDirectEndpointReport) { value.GrantRevision++ },
	} {
		changed := proto.CloneOf(report)
		alter(changed)
		if _, err := DecodeMySQLDirectEndpointAck(ack, changed); err == nil {
			t.Fatal("changed endpoint report received the original native receipt")
		}
		reopened := proto.CloneOf(assignment)
		reopened.VerifiedMysqlEndpoint.Report = changed
		if err := validateMySQLCommittedEndpoint(reopened, resumed, startEvidence); err == nil {
			t.Fatal("resumed cutover accepted different endpoint evidence")
		}
	}
}
