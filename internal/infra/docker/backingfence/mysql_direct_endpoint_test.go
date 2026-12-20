package backingfence

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestMySQLDirectEndpointRequiresTheCommittedStartAndExactNewGrant(t *testing.T) {
	input, at := mySQLDirectEndpointFixture(t)
	_, observation, err := openMySQLDirectEndpoint(input, at)
	if err != nil {
		t.Fatal(err)
	}
	observed := MySQLStartedCandidate{Prepared: observation.Intent.Candidate, StartedAt: observation.StartedAt,
		Network: observation.Network, EndpointID: observation.EndpointID, Address: observation.Address}
	if !matchesMySQLDirectEndpoint(observed, observation) {
		t.Fatal("the exact committed endpoint readback does not match")
	}
	observed.Address = "10.1.1.3"
	if matchesMySQLDirectEndpoint(observed, observation) {
		t.Fatal("the stable alias could report a different endpoint address")
	}
	for _, change := range []func(*MySQLDirectEndpointInput){
		func(value *MySQLDirectEndpointInput) { value.GrantRevision = input.StartedAck.GetReceiptRevision() },
		func(value *MySQLDirectEndpointInput) { value.Grant.After.SHA256 = strings.Repeat("f", 64) },
		func(value *MySQLDirectEndpointInput) {
			value.StartedReport = proto.CloneOf(value.StartedReport)
			value.StartedReport.EndpointId = strings.Repeat("4", 64)
		},
	} {
		changed := input
		change(&changed)
		if _, _, err := openMySQLDirectEndpoint(changed, at); err == nil {
			t.Fatal("the endpoint could be observed under a stale grant or foreign start")
		}
	}
}

func mySQLDirectEndpointFixture(t *testing.T) (MySQLDirectEndpointInput, time.Time) {
	t.Helper()
	start, at := mySQLCandidateStartFixture(t)
	finalReport, err := executionplan.DecodeMySQLFinalDataReport(start.FinalReport)
	if err != nil {
		t.Fatal(err)
	}
	final, err := executionplan.DecodeMySQLFinalDataAck(start.FinalAck, start.FinalReport)
	if err != nil {
		t.Fatal(err)
	}
	name, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	report, err := executionplan.EncodeMySQLCandidateStartedReport(
		start.FinalData.Fence.Attempt,
		executionplan.MySQLCandidateStartedWireObservation{
			Intent: executionplan.MySQLCandidateStartWireIntent{
				Grant:          start.Enable,
				GrantRevision:  start.EnableRevision,
				FinalDataProof: final.Proof,
				Candidate:      finalReport.Observation,
			},
			DispatchRevision: start.EnableRevision + 1, ObservedAt: at, StartedAt: at,
			Network: name, EndpointID: strings.Repeat("3", 64), Address: "10.1.1.2",
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	enabled := backingchange.Receipt{Effect: start.Enable, Observed: start.Enable.Target,
		Proof: workexecution.Input{ID: start.Enable.Plan.ID, SHA256: strings.Repeat("a", 64)}}
	ack, err := executionplan.EncodeMySQLCandidateStartedAck(report, enabled, report.GetDispatchRevision()+1)
	if err != nil {
		t.Fatal(err)
	}
	return MySQLDirectEndpointInput{
		Start:         start,
		StartedReport: report,
		StartedAck:    ack,
		GrantRevision: ack.GetReceiptRevision() + 1,
		Grant: backingchange.Effect{Plan: start.Enable.Plan, Sequence: 5, Step: backingchange.SwitchEndpoint,
			After: enabled.Proof, Target: enabled.Observed},
	}, at
}
