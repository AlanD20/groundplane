package operatorchatworkloads

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/taskinspection"
)

const taskDiagnosticCanary = "synthetic private diagnostic marker"

type taskDiagnosticReader struct {
	page       taskinspection.Page
	task       string
	cursor     string
	stageCalls []string
	t          *testing.T
}

func (reader *taskDiagnosticReader) WorkPage(
	_ context.Context, task, cursor string, size, revision int64,
) (taskinspection.Page, error) {
	reader.t.Helper()
	if task != reader.task || cursor != reader.cursor || size != 4 || revision != 0 {
		reader.t.Fatalf("unexpected Task page request: %q %q %d %d", task, cursor, size, revision)
	}
	return reader.page, nil
}

func (reader *taskDiagnosticReader) Stages(
	_ context.Context, task, work, attempt string, revision int64,
) (taskinspection.Stages, error) {
	reader.t.Helper()
	if task != reader.task || revision != reader.page.Revision {
		reader.t.Fatalf("diagnostic read escaped the Task snapshot: %q %d", task, revision)
	}
	reader.stageCalls = append(reader.stageCalls, work)
	if attempt == "original" {
		return taskinspection.Stages{
			Available: true,
			Items: []workexecution.Stage{
				{
					Key: "rollout_wait_candidate_ready", Name: taskDiagnosticCanary, State: workexecution.StageFailed,
					Observed: taskDiagnosticCanary, FailureCode: "healthcheck_curl_missing",
				},
				{Name: "Remove replacement", State: workexecution.StageSucceeded, Observed: "Cleanup completed"},
			},
		}, nil
	}
	return taskinspection.Stages{}, nil
}

func TestTaskDiagnosisKeepsFailureEvidenceWithinTenantAndSnapshot(t *testing.T) {
	task, tenant, other := ids.New(ids.KindTask), ids.New(ids.KindTenant), ids.New(ids.KindTenant)
	cursor, next := ids.New(ids.KindWorkItem), ids.New(ids.KindWorkItem)
	reader := &taskDiagnosticReader{
		t: t, task: task, cursor: cursor, page: taskinspection.Page{
			Task: taskinspection.Summary{
				ID: task, Scope: workexecution.Scope{TenantID: tenant}, Status: "attention_required",
				TargetName: taskDiagnosticCanary,
			},
			Preparation: &taskinspection.Preparation{
				Reason: taskDiagnosticCanary, Summary: taskDiagnosticCanary, NextAction: taskDiagnosticCanary,
			},
			Work: []taskinspection.Work{
				{
					ID: "running-1", ActiveAttemptID: "active-1", Phase: workexecution.Running,
					Preparation: &taskinspection.WorkPreparation{Summary: taskDiagnosticCanary},
				},
				{ID: "running-2", ActiveAttemptID: "active-2", Phase: workexecution.Running},
				{ID: "failed", ActiveAttemptID: "retry", Phase: workexecution.Attention,
					TargetName: taskDiagnosticCanary, OriginalFailure: &taskinspection.Attempt{ID: "original"}},
			},
			More: true, After: next, Revision: 8,
		},
	}
	tool := TaskTool(reader)
	ctx := t.Context()
	raw, err := json.Marshal(taskInput{ID: task, After: cursor})
	if err != nil {
		t.Fatal(err)
	}
	allowed := operatorchat.Authority{OperatorID: "operator", TenantIDs: []string{tenant}}
	denied := operatorchat.Authority{OperatorID: "operator", TenantIDs: []string{other}}
	plan, err := tool.Plan(ctx, allowed, raw)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := tool.Execute(ctx, denied, plan, ""); err == nil || result.Text != "" ||
		len(reader.stageCalls) != 0 {
		t.Fatalf("cross-Tenant task issued diagnostic reads or returned output: %+v, %v", result, err)
	}
	outcome, err := tool.Execute(ctx, allowed, plan, "")
	if err != nil {
		t.Fatal(err)
	}
	var result taskProgress
	if err := json.Unmarshal([]byte(outcome.Text), &result); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(outcome.Text, taskDiagnosticCanary) {
		t.Fatal("human-facing diagnostic text reached the provider projection")
	}
	if result.ID != task || result.NextWorkID != next || result.Preparation == nil ||
		result.Preparation.Reason != "" || result.Preparation.Summary == "" || len(result.WorkItems) != 3 ||
		result.WorkItems[0].Preparation == "" {
		t.Fatalf("task output omitted native detail or continuation: %+v", result)
	}
	failed := result.WorkItems[2]
	if failed.AttemptID != "original" || failed.Stage == nil || failed.Stage.State != workexecution.StageFailed ||
		failed.Stage.Name != "Check replacement readiness" || failed.Stage.FailureCode != "healthcheck_curl_missing" ||
		!strings.Contains(failed.Stage.Observed, "curl is not installed") {
		t.Fatalf("failure diagnosis was lost or replaced with cleanup: %+v", failed)
	}
	if strings.Join(reader.stageCalls, ",") != "failed,running-1" ||
		result.WorkItems[0].Diagnostic != "not_recorded" || result.WorkItems[1].Diagnostic != "" {
		t.Fatalf("unexpected diagnostic reads %v or Work evidence %+v", reader.stageCalls, result.WorkItems)
	}
}

func TestTaskDiagnosisOmitsUnclassifiedStageData(t *testing.T) {
	stage := projectTaskStage(workexecution.Stage{
		Key: "unknown_stage", Name: taskDiagnosticCanary,
		State: workexecution.StageFailed, Observed: taskDiagnosticCanary, FailureCode: taskDiagnosticCanary,
	})
	if stage.Name != "Execution stage" || stage.State != workexecution.StageFailed ||
		stage.Observed != "" || stage.FailureCode != "" {
		t.Fatal("unclassified native stage detail escaped the provider projection")
	}
}
