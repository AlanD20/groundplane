package releaseoperation

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestReviewedRollbackFencesPreparationAndPublication(t *testing.T) {
	review := &OperatorRollbackReview{
		EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
		Workload: operatorDeployGuard{
			HostID: ids.New(
				ids.KindHost,
			), ServingReleaseID: ids.New(ids.KindDeployment), RuntimeRevision: 22, ProjectionRevision: 23,
		},
		AcknowledgedRuntimeRevision: 24,
		Historical: releasequeries.ExactRollbackSource{
			ReleaseID: ids.New(ids.KindDeployment), PublicationID: ids.NewULID(), IndexRevision: 10,
			IntentRevision: 11, CheckpointRevision: 12, PublicationRevision: 13, TerminalRevision: 14, RetentionRevision: 15,
		},
	}
	request := etcd.DirectReleasePreparation{
		Intent: release.Intent{
			RollbackSourceReleaseID: review.Historical.ReleaseID,
			PriorServingReleaseID:   review.Workload.ServingReleaseID,
		},
		Configuration: runtimeconfiguration.WorkCapture{
			Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: review.Workload.HostID},
		},
		Predecessor: etcd.BlueprintNativePredecessorCapture{
			RuntimeRevision: 24, ProjectionRevision: 23,
			Serving: &releaserender.ServiceLifecycleRelease{ServingReleaseID: review.Workload.ServingReleaseID},
		},
	}
	guards, err := preparedRollbackConditions(review, request)
	if err != nil {
		t.Fatal(err)
	}
	store := &directPublicationStore{revision: 40, values: make(map[string]*keyvalue.KeyValue)}
	for _, guard := range guards {
		store.values[guard.Key] = &keyvalue.KeyValue{Key: guard.Key, ModRevision: guard.ModRevision}
	}
	if err := keyvalue.CheckExactConditions(t.Context(), store, guards, 40); err != nil {
		t.Fatalf("unchanged Rollback could not publish: %v", err)
	}
	for _, key := range []string{releases.ReleaseRetentionKey(review.Historical.ReleaseID), serviceruntimerecord.Key(review.ServiceID)} {
		entry := store.values[key]
		if entry == nil {
			t.Fatalf("Rollback did not guard %s", key)
		}
		entry.ModRevision++
		err := keyvalue.CheckExactConditions(t.Context(), store, guards, 40)
		kind, _ := errs.KindOf(err)
		if kind != errs.KindStateConflict {
			t.Fatalf("Rollback could publish after replacing authority: %v", err)
		}
		entry.ModRevision--
	}
	request.Intent.RollbackSourceReleaseID = ids.New(ids.KindDeployment)
	if _, err := preparedRollbackConditions(review, request); err == nil {
		t.Fatal("prepared Rollback changed the historical source identity")
	}
}
