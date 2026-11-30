package releaseoperation

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

func TestGitPredecessorRejectsReselectionAndFencesGraphPublication(t *testing.T) {
	ctx := t.Context()
	store := &directPublicationStore{values: make(map[string]*keyvalue.KeyValue)}
	serviceID := ids.New(ids.KindService)
	hostID := ids.New(ids.KindHost)
	servingID := ids.New(ids.KindDeployment)
	projectionKey, runtimeKey := releases.ReleaseProjectionKey(serviceID), serviceruntimerecord.Key(serviceID)
	if _, err := store.Put(ctx, projectionKey, []byte(servingID)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, runtimeKey, []byte(servingID)); err != nil {
		t.Fatal(err)
	}
	expected := GitPredecessor{HostID: hostID, ServingReleaseID: servingID}
	request := etcd.DirectReleasePreparation{
		Intent: release.Intent{PriorServingReleaseID: servingID},
		Predecessor: etcd.BlueprintNativePredecessorCapture{
			ServiceID: serviceID, ProjectionRevision: store.values[projectionKey].ModRevision,
			RuntimeRevision: store.values[runtimeKey].ModRevision,
			Serving:         &releaserender.ServiceLifecycleRelease{ServingReleaseID: servingID},
		},
		Configuration: runtimeconfiguration.WorkCapture{Placement: workexecution.Placement{HostID: hostID}},
	}
	guards, err := expected.preparationConditions(request)
	if err != nil {
		t.Fatal(err)
	}
	publication := []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: "/test/git-graph", Value: []byte("promoted")}}
	if result, err := store.Transact(ctx, guards, publication); err != nil || !result.Succeeded {
		t.Fatalf("exact incumbent did not authorize publication: %v", err)
	}
	otherHost := request
	otherHost.Configuration.Placement.HostID = ids.New(ids.KindHost)
	if _, err := expected.preparationConditions(otherHost); err == nil {
		t.Fatal("different Host authorized publication")
	}
	newServingID := ids.New(ids.KindDeployment)
	otherRelease := request
	otherRelease.Intent.PriorServingReleaseID = newServingID
	otherRelease.Predecessor.Serving = &releaserender.ServiceLifecycleRelease{ServingReleaseID: newServingID}
	if _, err := expected.preparationConditions(otherRelease); err == nil {
		t.Fatal("different Release on the same Host authorized publication")
	}
	if _, err := store.Put(ctx, runtimeKey, []byte(newServingID)); err != nil {
		t.Fatal(err)
	}
	if result, err := store.Transact(ctx, guards, publication); err != nil || result.Succeeded {
		t.Fatalf("changed runtime after capture authorized publication: %v", err)
	}
}
