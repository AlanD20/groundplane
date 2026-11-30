package ingressexecution

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestIngressFailureDiagnosticKeepsTerminalWireAndDigest(t *testing.T) {
	plan := privateEdgeWirePlan()
	attempt := privateEdgeWireAttempt(t, plan)
	ordinary := Report{Result: Uncertain}
	observed := Report{Result: Uncertain, FailureStage: FailureTLS}
	baseline, err := EncodeReport(attempt, ordinary)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := EncodeReport(attempt, observed)
	if err != nil || !proto.Equal(baseline, wire) {
		t.Fatalf("local diagnostic changed native terminal wire: %v", err)
	}
	conventional, err := ResultReference(attempt, ordinary)
	if err != nil || conventional.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(`{"result":"uncertain"}`))) {
		t.Fatalf("canonical uncertainty changed identity: %+v, %v", conventional, err)
	}
	request := EncodeFailureDiagnostic(wire, observed.FailureStage)
	encoded, err := proto.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	var incoming agentpb.PublicIngressFailureDiagnostic
	if err := proto.Unmarshal(encoded, &incoming); err != nil {
		t.Fatal(err)
	}
	supplied, decoded, err := DecodeFailureDiagnostic(&incoming, attempt.Executor)
	if err != nil || supplied != attempt || decoded != observed {
		t.Fatalf("sidecar did not retain the diagnostic and settled identity: %+v, %v", decoded, err)
	}
	diagnostic, err := ResultReference(supplied, decoded)
	if err != nil || diagnostic != conventional {
		t.Fatalf("sidecar disagrees with the original native terminal reference: %+v, %v", diagnostic, err)
	}
}

func TestIngressFailureDiagnosticRejectsUnwitnessedAndPruneStages(t *testing.T) {
	plan := privateEdgeWirePlan()
	attempt := privateEdgeWireAttempt(t, plan)
	recovery := attempt
	recovery.Direction, recovery.Number = workexecution.Recovery, 2
	for _, check := range []struct {
		name    string
		attempt workexecution.Attempt
		report  Report
		stage   agentpb.PublicIngressFailureStage
	}{
		{"unknown", attempt, Report{Result: Uncertain}, agentpb.PublicIngressFailureStage(999)},
		{"on success", attempt, Report{Result: Applied, Receipt: plan.Predecessor}, encodeFailureStage(FailureTLS)},
		{"recovery restoration", recovery, Report{Result: Restored, Receipt: plan.Predecessor}, encodeFailureStage(FailureTLS)},
	} {
		t.Run(check.name, func(t *testing.T) {
			wire, err := EncodeReport(check.attempt, check.report)
			if err != nil {
				t.Fatal(err)
			}
			_, _, err = DecodeFailureDiagnostic(
				&agentpb.PublicIngressFailureDiagnostic{Result: wire, FailureStage: check.stage}, attempt.Executor,
			)
			if err == nil {
				t.Fatal("accepted a nonactivation diagnostic")
			}
		})
	}
	if err := (Report{Result: Uncertain, FailureStage: FailureTLS}).ValidateForRestoredPrivateEdgePrune(
		RestoredPrivateEdgePrunePlan{},
	); err == nil {
		t.Fatal("accepted a diagnostic from the prune runtime")
	}
}
