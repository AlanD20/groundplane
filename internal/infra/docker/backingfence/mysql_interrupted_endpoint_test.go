package backingfence

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLInterruptedEndpointSeparatesPhysicalStartAndReadbackWindows(t *testing.T) {
	input, _ := mySQLDirectEndpointFixture(t)
	started, err := executionplan.DecodeMySQLCandidateStartedReport(input.StartedReport)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := executionplan.DecodeMySQLCandidateStartedAck(input.StartedAck, input.StartedReport)
	if err != nil {
		t.Fatal(err)
	}
	old := input.Start.FinalData.Fence.Attempt
	replacement := old.Executor
	replacement.Generation++
	late := old.Deadline.Add(time.Minute)
	startScope := &agentpb.BackingChangeMySQLStartReadbackScope{
		Intent: proto.CloneOf(input.StartedReport.GetIntent()), ForwardStartedAtUnixNano: old.StartedAt.UnixNano(),
		ReplacementHostId: replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		DispatchRevision: started.DispatchRevision, DispatchAdmittedAtUnixNano: started.StartedAt.UnixNano(),
		LeaseRevision: started.DispatchRevision + 1, AdmittedAtUnixNano: late.UnixNano(),
		ExpiresAtUnixNano: late.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}
	started.ObservedAt = late.Add(time.Second)
	recovered, err := executionplan.EncodeMySQLStartReadbackReport(startScope, started)
	if err != nil {
		t.Fatal(err)
	}
	input.StartedReport, err = executionplan.EncodeRecoveredMySQLCandidateStarted(recovered)
	if err != nil {
		t.Fatal(err)
	}
	input.StartedAck, err = executionplan.EncodeMySQLCandidateStartedAck(
		input.StartedReport,
		receipt,
		startScope.LeaseRevision+1,
	)
	if err != nil {
		t.Fatal(err)
	}
	input.GrantRevision = input.StartedAck.GetReceiptRevision() + 1
	lease := MySQLInterruptedEndpointRecovery{Replacement: replacement, Revision: input.GrantRevision + 1,
		AdmittedAt: late.Add(2 * time.Second), ExpiresAt: late.Add(time.Minute)}
	now := late.Add(3 * time.Second)
	if _, got, err := openMySQLDirectEndpoint(input, lease.AdmittedAt); err != nil || got != started {
		t.Fatalf("the observed Start could not be reopened after the original deadline: %v", err)
	}
	if !lease.validLease(input, started, now) {
		t.Fatal("exact pending endpoint grant had no readback authority")
	}
	if _, _, err := openMySQLDirectEndpoint(input, old.Deadline); err == nil {
		t.Fatal("late Start readback was treated as evidence already observed under the original window")
	}
	for _, edit := range []func(*MySQLInterruptedEndpointRecovery){
		func(value *MySQLInterruptedEndpointRecovery) { value.AdmittedAt = late },
		func(value *MySQLInterruptedEndpointRecovery) { value.ExpiresAt = now },
		func(value *MySQLInterruptedEndpointRecovery) { value.Revision = input.GrantRevision },
		func(value *MySQLInterruptedEndpointRecovery) { value.Replacement.Generation-- },
		func(value *MySQLInterruptedEndpointRecovery) { value.CertificateSHA256[0] = 1 },
	} {
		foreign := lease
		edit(&foreign)
		if foreign.validLease(input, started, now) {
			t.Fatal("foreign Start, actor, certificate or lease was admitted")
		}
	}
}
