package environmentprovision

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
)

func TestCapturedEnvironmentMatchesNativeRecoveryRetry(t *testing.T) {
	at := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	scope := workexecution.Scope{TenantID: ids.New(ids.KindTenant), ProjectID: ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment)}
	const root = "/var/lib/groundplane/vol"
	taskID := ids.New(ids.KindTask)
	input := Input{TaskID: taskID, WorkItemID: ids.New(ids.KindWorkItem), PlanID: ids.New(ids.KindPlan),
		Scope: scope, HostID: ids.New(ids.KindHost), VolumeRoot: root, CreatedAt: at,
		Environment: hierarchy.EnvironmentRecord{
			ID: scope.EnvironmentID, ProjectID: scope.ProjectID, Name: "placement", NetworkPool: "10.58.48.0/24",
			VolumeDir:         filepath.Join(root, scope.TenantID, scope.ProjectID, scope.EnvironmentID),
			ProvisioningState: hierarchy.EnvironmentProvisioningProvisioning, CreateTaskID: taskID, CreatedAt: at,
		}}
	task, item, err := input.Work()
	if err != nil {
		t.Fatal(err)
	}
	identity := workexecution.Identity{Executor: workexecution.Agent, HostID: input.HostID,
		AgentID: ids.New(ids.KindAgent), Generation: 1}
	item, attempt, err := workexecution.Assign(
		item,
		identity,
		ids.New(ids.KindAttempt),
		workexecution.Forward,
		at,
		item.Deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	failure := workexecution.Completion{Outcome: workexecution.Failed, Evidence: *item.Input}
	item, attempt, err = workexecution.Finish(item, attempt, failure, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	retryAt := at.Add(time.Hour)
	retry, err := workexecution.Retry(item, attempt, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: failure.Evidence, NotBefore: retryAt, Deadline: retryAt.Add(WorkTimeout),
	}, retryAt)
	if err != nil {
		t.Fatal(err)
	}
	task.Deadline = retry.Deadline
	if err := input.Match(task, retry); err != nil {
		t.Fatalf("legitimate recovery retry lost its captured directory authority: %v", err)
	}
	tooLong := retry
	tooLong.Deadline = retry.Deadline.Add(time.Second)
	task.Deadline = tooLong.Deadline
	if err := input.Match(task, tooLong); err == nil {
		t.Fatal("retry outside the provisioning execution window was accepted")
	}
	retry.Placement.HostID = ids.New(ids.KindHost)
	if err := input.Match(task, retry); err == nil {
		t.Fatal("retry on another host inherited directory authority")
	}
}
