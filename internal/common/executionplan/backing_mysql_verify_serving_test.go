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

func TestMySQLServingWireBindsCommittedEndpointAndExactSQLReport(t *testing.T) {
	assignment, cutover := mySQLStartedAssignmentFixture(t)
	started := assignment.GetVerifiedMysqlStarted().GetReport()
	wire := started.GetIntent().GetAttempt()
	attempt, err := workexecution.DecodeAgentAttempt(wire, workexecution.Identity{Executor: workexecution.Agent,
		HostID: wire.GetHostId(), AgentID: wire.GetAgentId(), Generation: wire.GetExecutorGeneration()})
	if err != nil {
		t.Fatal(err)
	}
	at := started.GetObservedAt().AsTime()
	attempt.StartedAt = &at
	prepared := cutover.Receipts[3]
	makeRef := func(value string) workexecution.Input {
		return workexecution.Input{ID: prepared.Effect.Plan.ID, SHA256: strings.Repeat(value, 64)}
	}
	endpointEffect := backingchange.Effect{Plan: prepared.Effect.Plan, Sequence: 5, Step: backingchange.SwitchEndpoint,
		Target: prepared.Observed, After: prepared.Proof}
	endpoint := backingchange.Receipt{Effect: endpointEffect, Observed: endpointEffect.Target, Proof: makeRef("e")}
	endpointReport, err := EncodeMySQLDirectEndpointReport(started, endpointEffect, 88, at, "reviewed-db-alias")
	if err != nil {
		t.Fatal(err)
	}
	endpointAck, err := EncodeMySQLDirectEndpointAck(endpointReport, endpoint, 89)
	if err != nil {
		t.Fatal(err)
	}
	assignment.VerifiedMysqlEndpoint = &agentpb.BackingChangeMySQLCommittedEndpoint{
		Report: endpointReport,
		Ack:    endpointAck,
	}
	startEvidence, err := openMySQLStartedAssignment(assignment, cutover, true)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.Effect{Plan: prepared.Effect.Plan, Sequence: 6, Step: backingchange.VerifyServing,
		Target: endpoint.Observed, After: endpoint.Proof}
	observation := MySQLServingWireObservation{Grant: grant, GrantRevision: 90, ObservedAt: at, ServerVersion: "8.4.4",
		ServerUUID: startEvidence.Observation.Intent.Candidate.Storage.ServerUUID, Source: makeRef("a"), Consumers: makeRef("b")}
	report, err := EncodeMySQLServingReport(attempt, observation)
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.Receipt{Effect: grant, Observed: grant.Target, Proof: makeRef("c")}
	ack, err := EncodeMySQLServingAck(report, receipt, 91)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeMySQLServingAck(ack, report); err != nil || got != receipt {
		t.Fatalf("the exact SQL report did not round-trip: %+v %v", got, err)
	}
	resumed := cutover
	resumed.Receipts = append(resumed.Receipts, endpoint, receipt)
	review := backingchange.Plan{RestoreArtifact: &observation.Source, Consumers: observation.Consumers}
	if err := validateMySQLCommittedServing(assignment, review, resumed, startEvidence); err == nil {
		t.Fatal("resumed cutover lost its serving report without being rejected")
	}
	assignment.VerifiedMysqlServing = &agentpb.BackingChangeMySQLCommittedServing{Report: report, Ack: ack}
	if err := validateMySQLCommittedServing(assignment, review, resumed, startEvidence); err != nil {
		t.Fatalf("the exact serving report could not resume after reconnect: %v", err)
	}
	replacement := attempt.Executor
	replacement.Generation++
	lateAt := attempt.Deadline.Add(time.Minute)
	lease := observation.GrantRevision + 1
	scope := &agentpb.BackingChangeMySQLVerifyServingReadbackScope{Endpoint: assignment.VerifiedMysqlEndpoint,
		ForwardStartedAtUnixNano: attempt.AssignedAt.UnixNano(), ReplacementHostId: replacement.HostID,
		ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		GrantRevision: observation.GrantRevision, LeaseRevision: lease,
		AdmittedAtUnixNano: lateAt.UnixNano(), ExpiresAtUnixNano: lateAt.Add(MySQLReplacementReadbackTTL).UnixNano()}
	recovered := observation
	recovered.ObservedAt, recovered.AccessProofRevision = lateAt.Add(time.Second), lease+1
	late, err := EncodeMySQLVerifyServingReadbackReport(scope, recovered)
	if err != nil {
		t.Fatal(err)
	}
	if _, got, err := OpenMySQLVerifyServingReadbackReport(late, replacement); err != nil || got != recovered {
		t.Fatalf("the replacement did not reopen its exact serving report: %+v %v", got, err)
	}
	lateAck, err := EncodeMySQLServingAck(late.GetObserved(), receipt, lease+2)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateMySQLVerifyServingReadbackAck(&agentpb.BackingChangeMySQLVerifyServingReadbackAck{
		Accepted: late, Receipt: lateAck,
	}, late, replacement); err != nil {
		t.Fatal(err)
	}
	olderProof := proto.CloneOf(late)
	olderProof.Observed.AccessProofRevision = lease
	if _, _, err := OpenMySQLVerifyServingReadbackReport(olderProof, replacement); err == nil {
		t.Fatal("a replacement reused credential proof predating its lease")
	}
	if _, _, err := OpenMySQLVerifyServingReadbackReport(late, attempt.Executor); err == nil {
		t.Fatal("the original executor authenticated a replacement verification report")
	}
	for _, edit := range []func(*agentpb.BackingChangeMySQLServingReport){
		func(value *agentpb.BackingChangeMySQLServingReport) { value.Grant.GrantRevision++ },
		func(value *agentpb.BackingChangeMySQLServingReport) {
			value.Grant.Effect = append(value.Grant.Effect, ' ')
		},
		func(value *agentpb.BackingChangeMySQLServingReport) { value.Source.Sha256[0]++ },
		func(value *agentpb.BackingChangeMySQLServingReport) { value.Consumers.Sha256[0]++ },
		func(value *agentpb.BackingChangeMySQLServingReport) { value.ServerVersion = "8.4.5" },
	} {
		changed := proto.CloneOf(report)
		edit(changed)
		if _, err := DecodeMySQLServingAck(ack, changed); err == nil {
			t.Fatal("the SQL acknowledgement accepted a modified report")
		}
		reopened := proto.CloneOf(assignment)
		reopened.VerifiedMysqlServing.Report = changed
		if err := validateMySQLCommittedServing(reopened, review, resumed, startEvidence); err == nil {
			t.Fatal("resumed cutover allowed a substituted serving report")
		}
	}
	lookup := &agentpb.BackingChangeMySQLServingAccessRequest{
		Scope: report, EndpointRevision: endpointAck.GetReceiptRevision(),
		Action: &agentpb.BackingChangeMySQLServingAccessRequest_Lookup{Lookup: true},
	}
	proof := &agentpb.BackingChangeMySQLServingAccessAck{Accepted: proto.CloneOf(lookup), ProofRevision: 91}
	if err := OpenMySQLServingAccessAck(proof, lookup); err == nil {
		t.Fatal("connected serving proof omitted the original candidate certificate")
	}
	certificate := [32]byte{1}
	proof.CertificateSha256 = certificate[:]
	if err := OpenMySQLServingAccessAck(proof, lookup); err != nil {
		t.Fatal(err)
	}
	foreign := proto.CloneOf(lookup)
	foreign.EndpointRevision--
	if err := OpenMySQLServingAccessAck(proof, foreign); err == nil {
		t.Fatal("proof matched a different endpoint revision")
	}
	proof.Ciphertext = []byte("credential")
	if err := OpenMySQLServingAccessAck(proof, lookup); err == nil {
		t.Fatal("read-only proof lookup accepted credential delivery")
	}
	report.AccessProofRevision = 91
	if _, err := EncodeMySQLServingAck(report, receipt, 91); err == nil {
		t.Fatal("serving receipt did not follow access proof")
	}
	if _, err := EncodeMySQLServingAck(report, receipt, 92); err != nil {
		t.Fatal(err)
	}
}
