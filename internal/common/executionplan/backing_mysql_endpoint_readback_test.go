package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLEndpointReadbackRetainsOriginalStartAfterDeadline(t *testing.T) {
	assignment, _ := mySQLStartedAssignmentFixture(t)
	started := assignment.GetVerifiedMysqlStarted()
	observation, err := DecodeMySQLCandidateStartedReport(started.GetReport())
	if err != nil {
		t.Fatal(err)
	}
	old := started.GetReport().GetIntent().GetAttempt()
	replacement := rollbackEchoIdentity(old)
	replacement.Generation++
	at := old.GetDeadline().AsTime().Add(time.Minute)
	grantRevision := started.GetAck().GetReceiptRevision() + 1
	scope := &agentpb.BackingChangeMySQLEndpointReadbackScope{
		Started:                  started,
		ForwardStartedAtUnixNano: old.GetAssignedAt().AsTime().UnixNano(),
		ReplacementHostId:        replacement.HostID,
		ReplacementAgentId:       replacement.AgentID,
		ReplacementGeneration:    replacement.Generation,
		GrantRevision:            grantRevision,
		LeaseRevision:            grantRevision + 1,
		AdmittedAtUnixNano:       at.UnixNano(),
		ExpiresAtUnixNano:        at.Add(MySQLReplacementReadbackTTL).UnixNano(),
	}
	report, err := EncodeMySQLEndpointReadbackReport(scope, observation, "reviewed-db-alias", at)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := EncodeRecoveredMySQLDirectEndpoint(report)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := DecodeMySQLDirectEndpointReport(projected)
	if err != nil || observed.Started != observation || !observed.ObservedAt.Equal(at) {
		t.Fatalf("the endpoint lost the committed Start or fresh observation: %+v %v", observed, err)
	}
	if _, err := MySQLDirectEndpointReportRoute(projected); err == nil {
		t.Fatal("late replacement observation entered the original Agent's report path")
	}
	receipt := backingchange.Receipt{Effect: observed.Grant, Observed: observed.Grant.Target,
		Proof: workexecution.Input{ID: observed.Grant.Plan.ID, SHA256: strings.Repeat("c", 64)}}
	ack, err := EncodeMySQLDirectEndpointAck(projected, receipt, scope.LeaseRevision+1)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateMySQLEndpointReadbackAck(&agentpb.BackingChangeMySQLEndpointReadbackAck{Accepted: report, Receipt: ack}, report, replacement); err != nil {
		t.Fatal(err)
	}
	changed := proto.CloneOf(report)
	changed.EndpointId = strings.Repeat("e", 64)
	if _, _, err := OpenMySQLEndpointReadbackReport(changed, replacement); err == nil {
		t.Fatal("the readback accepted a different endpoint from the committed Start")
	}
	changed = proto.CloneOf(report)
	changed.Scope.LeaseRevision--
	if _, _, err := OpenMySQLEndpointReadbackReport(changed, replacement); err == nil {
		t.Fatal("the readback accepted its own underlying grant as the later lease")
	}
	projected.Recovered = nil
	if _, err := DecodeMySQLDirectEndpointReport(projected); err == nil {
		t.Fatal("late observation lost its replacement authorization")
	}
}
