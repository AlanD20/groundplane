package publicingressoperator

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestIngressDiagnosticReplayIsBoundToSettledEvidence(t *testing.T) {
	report := ingressexecution.Report{Result: ingressexecution.Uncertain, FailureStage: ingressexecution.FailureTLS}
	attempt := settledDiagnosticAttempt(t, report)
	d := &ingressDiagnosticFixture{outage: true}
	work := &Work{diagnostics: d}
	work.publishIngressFailure(t.Context(), attempt, report)
	if d.losses != 1 || len(d.stages) != 1 {
		t.Fatal("unavailable diagnostics did not record incomplete observation")
	}
	d.outage = false
	work.publishIngressFailure(t.Context(), attempt, report)
	if len(d.stages) != 2 || !reflect.DeepEqual(d.stages[0], d.stages[1]) {
		t.Fatal("repeated exact evidence changed the diagnostic")
	}
	if stage := d.stages[1]; stage.Validate() != nil || stage.FailureCode != "public_ingress.tls" ||
		!strings.Contains(stage.Observed, "Groundplane still needs to verify") {
		t.Fatalf("check failed without the expected safe uncertainty guidance: %+v", stage)
	}
	otherResult := *attempt.Result
	otherResult.SHA256 = strings.Repeat("c", 64)
	mismatched := attempt
	mismatched.Result = &otherResult
	work.publishIngressFailure(t.Context(), mismatched, report)
	if len(d.stages) != 2 {
		t.Fatal("foreign terminal digest published a diagnostic")
	}
	if d.attempt.ID != attempt.ID || !reflect.DeepEqual(d.attempt.Result, attempt.Result) || d.sequence != 1 {
		t.Fatal("diagnostic changed the terminal attempt, result or publication sequence")
	}
}

func TestIngressDiagnosticDescribesVerifiedRestoration(t *testing.T) {
	report := ingressexecution.Report{
		Result:       ingressexecution.Restored,
		FailureStage: ingressexecution.FailureOrigin,
		Receipt: &ingressexecution.Receipt{
			Revision:  4,
			RuntimeID: strings.Repeat("a", 64),
			Digest:    "sha256:" + strings.Repeat("b", 64),
		},
	}
	stage, ok := ingressFailureDiagnostic(settledDiagnosticAttempt(t, report), report)
	if !ok || stage.FailureCode != "public_ingress.origin" || stage.State != workexecution.StageFailed ||
		!strings.Contains(stage.Observed, "verified the previous ingress configuration") {
		t.Fatalf("failed origin with verified restoration displayed incorrectly: %+v", stage)
	}
}

func settledDiagnosticAttempt(t *testing.T, report ingressexecution.Report) workexecution.Attempt {
	t.Helper()
	started := time.Now().UTC().Truncate(time.Second)
	finished := started.Add(time.Second)
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem), TaskID: ids.New(ids.KindTask),
		Number: 1, Direction: workexecution.Forward,
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1,
		},
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		AssignedAt: started.Add(-time.Second), StartedAt: &started, Deadline: started.Add(time.Minute),
	}
	ref, err := ingressexecution.ResultReference(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	attempt.Outcome, attempt.FinishedAt, attempt.Result = workexecution.Failed, &finished, &ref
	return attempt
}

type ingressDiagnosticFixture struct {
	outage   bool
	losses   int
	attempt  workexecution.Attempt
	sequence uint64
	stages   []workexecution.Stage
}

func (d *ingressDiagnosticFixture) ReportResult(
	_ context.Context, attempt workexecution.Attempt, sequence uint64, stage workexecution.Stage,
) error {
	d.attempt, d.sequence = attempt, sequence
	d.stages = append(d.stages, stage)
	if d.outage {
		return errors.New("diagnostic storage unavailable")
	}
	return nil
}

func (d *ingressDiagnosticFixture) MarkIncomplete(
	context.Context,
	string,
	string,
	string,
	workexecution.Identity,
) error {
	d.losses++
	return nil
}
