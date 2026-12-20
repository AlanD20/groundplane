package executionplan

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLInterruptedStartReadbackUsesIndependentLease(t *testing.T) {
	assignment, _ := mySQLStartedAssignmentFixture(t)
	started := assignment.GetVerifiedMysqlStarted().GetReport()
	old := started.GetIntent().GetAttempt()
	observed, err := DecodeMySQLCandidateStartedReport(started)
	if err != nil {
		t.Fatal(err)
	}
	replacement := rollbackEchoIdentity(old)
	replacement.Generation++
	late := old.GetDeadline().AsTime().Add(time.Hour)
	scope := &agentpb.BackingChangeMySQLStartReadbackScope{
		Intent: proto.CloneOf(started.GetIntent()), ForwardStartedAtUnixNano: old.GetAssignedAt().AsTime().UnixNano(),
		ReplacementHostId: replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		DispatchRevision: observed.DispatchRevision, DispatchAdmittedAtUnixNano: observed.StartedAt.Add(-time.Millisecond).UnixNano(),
		LeaseRevision: observed.DispatchRevision + 1, AdmittedAtUnixNano: late.UnixNano(),
		ExpiresAtUnixNano: late.Add(MySQLReplacementReadbackTTL).UnixNano(),
	}
	observed.ObservedAt = late.Add(time.Second)
	report, err := EncodeMySQLStartReadbackReport(scope, observed)
	if err != nil {
		t.Fatal(err)
	}
	opened, readback, err := OpenMySQLStartReadbackReport(report, replacement)
	if err != nil || readback != observed || opened.Replacement != replacement {
		t.Fatalf("read-only recovery after the original deadline failed: %+v %+v %v", opened, readback, err)
	}
	retained, err := EncodeRecoveredMySQLCandidateStarted(report)
	if err != nil {
		t.Fatal(err)
	}
	if actual, err := DecodeMySQLCandidateStartedReport(retained); err != nil || actual != readback {
		t.Fatalf("retained checkpoint did not preserve the recovered observation: %+v %v", actual, err)
	}
	if _, err := MySQLCandidateStartedReportRoute(retained); err == nil {
		t.Fatal("replacement observation entered the original Agent's report path")
	}
	forged := proto.CloneOf(retained)
	forged.EndpointId = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	if _, err := DecodeMySQLCandidateStartedReport(forged); err == nil {
		t.Fatal("retained checkpoint accepted a different endpoint from its recovery proof")
	}
	for _, update := range []func(*agentpb.BackingChangeMySQLStartReadbackReport){
		func(r *agentpb.BackingChangeMySQLStartReadbackReport) {
			r.StartedAtUnixNano = old.GetDeadline().AsTime().UnixNano()
		},
		func(r *agentpb.BackingChangeMySQLStartReadbackReport) {
			r.StartedAtUnixNano = r.Scope.DispatchAdmittedAtUnixNano - 1
		},
		func(r *agentpb.BackingChangeMySQLStartReadbackReport) {
			r.ObservedAtUnixNano = r.Scope.ExpiresAtUnixNano
		},
		func(r *agentpb.BackingChangeMySQLStartReadbackReport) {
			r.Scope.LeaseRevision = r.Scope.DispatchRevision
		},
		func(r *agentpb.BackingChangeMySQLStartReadbackReport) {
			r.Scope.Intent.Action = MySQLCandidateStartLookup
		},
	} {
		changed := proto.CloneOf(report)
		update(changed)
		if _, _, err := OpenMySQLStartReadbackReport(changed, replacement); err == nil {
			t.Fatal("invalid Start readback authority or observation was accepted")
		}
	}
	if _, _, err := OpenMySQLStartReadbackReport(report, workexecution.Identity{}); err == nil {
		t.Fatal("readback accepted an unauthenticated replacement")
	}
}
