package gitreleasebridge

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitRefreshFinishUsesOnlyTheCapturedFetchPlan(t *testing.T) {
	expected, plan := managedGitFixture()
	expected.Kind, expected.TaskID, expected.FetchTaskID = gitdelivery.TaskDeploy, ids.New(
		ids.KindTask,
	), plan.TaskID
	store := managedGitReadFixture{revision: 10, entries: make(map[string]keyvalue.KeyValue)}
	bridge := Service{store: &store}
	change, err := remoteimages.PreparePlan(plan)
	if err != nil {
		t.Fatal(err)
	}
	condition := keyvalue.Condition{Key: remoteimages.PlanKey(plan.TaskID), ModRevision: 5}
	store.put(change, condition.ModRevision)
	finished := workqueue.FinishedWork{ReadRevision: store.revision, Task: workqueue.TaskSnapshot{
		Task: workexecution.Task{
			ID:       expected.TaskID,
			Scope:    plan.Git.Scope,
			TargetID: plan.Git.ServiceID,
		},
	}}
	preparation := etcd.DirectReleasePreparation{
		Remote: &etcd.DirectReleaseRemoteSource{
			Executor: plan.Executor, GitFetchTaskID: plan.TaskID, Conditions: []keyvalue.Condition{condition},
		},
		GitRefresh: &etcd.DirectReleaseGitRefresh{Reservation: storage.GitRefreshReservation{
			SourceHostID: plan.Executor.HostID, SourceReleaseID: plan.Git.ServingReleaseID,
		}},
		Intent: release.Intent{
			CandidateWorkload: release.WorkloadSeal{RequestedReference: plan.Image.Reference()},
		},
	}
	input, guard, err := bridge.gitRefreshFinishInput(t.Context(), finished, preparation)
	if err != nil || input != expected || guard != condition {
		t.Fatalf(
			"exact Fetch did not resolve its Run completion: input %v, guard %v, err %v",
			input,
			guard,
			err,
		)
	}
	store.put(change, 6)
	if _, _, err := bridge.gitRefreshFinishInput(t.Context(), finished, preparation); err == nil {
		t.Fatal("Git refresh accepted a newer Fetch plan revision")
	}
}
