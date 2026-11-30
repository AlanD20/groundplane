package releaseoperation

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestRemoteGitDeployRequiresExactSettledFetchAuthority(t *testing.T) {
	ctx := t.Context()
	store := &directPublicationStore{values: make(map[string]*keyvalue.KeyValue)}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	service := &Service{queue: queue, remotePlacement: &remoteDeploymentPreparation{store: store}}
	predecessor := GitPredecessor{HostID: ids.New(ids.KindHost), ServingReleaseID: ids.New(ids.KindDeployment)}
	serviceID, requestID := ids.New(ids.KindService), ids.New(ids.KindOperation)
	scope := workexecution.Scope{
		TenantID: ids.New(
			ids.KindTenant,
		), ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment),
	}
	executor := workexecution.Identity{
		Executor: workexecution.Agent, HostID: predecessor.HostID, AgentID: ids.New(ids.KindAgent), Generation: 5,
	}
	configDigest := "sha256:" + strings.Repeat("b", 64)
	plan := remoteimages.Plan{
		TaskID: ids.New(ids.KindTask), Executor: executor,
		Image: imagefetch.Plan{
			Repository:     imagefetch.RegistryAuthority + "/gitdelivery/" + strings.ToLower(serviceID+"/"+requestID),
			ManifestDigest: "sha256:" + strings.Repeat("a", 64), ConfigDigest: configDigest, Architecture: "amd64",
		},
		Git: &remoteimages.GitAuthority{
			Scope: scope, ServiceID: serviceID, RequestID: requestID, ServingReleaseID: predecessor.ServingReleaseID,
			ManifestSize: 432, Blobs: []remoteimages.GitBlob{{Digest: configDigest, Size: 10}},
		},
	}
	plan.Image.Requested = plan.Image.Reference()
	image := plan.Image.Reference()
	stage, err := remoteimages.PreparePlan(plan)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := queue.Commit(ctx, stage); err != nil || !result.Succeeded {
		t.Fatalf("stage Fetch plan: %v", err)
	}
	witness, err := plan.GitWitness(configDigest)
	if err != nil {
		t.Fatal(err)
	}
	settled, err := remoteimages.PrepareGitWitness(witness, 0)
	if err != nil {
		t.Fatal(err)
	}
	finished := time.Now().UTC()
	retained := finished.Add(time.Hour * 24)
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("e", 64)}
	fetch := workexecution.Task{
		ID: plan.TaskID, Scope: scope, Actor: workexecution.OperatorActor, Action: workexecution.ActionFetch,
		TargetID: predecessor.HostID, TargetName: image, Intent: input, AcceptedIntent: &input,
		CreatedAt: finished.Add(-time.Minute), UpdatedAt: finished, Deadline: finished.Add(time.Minute),
		ExpectedItems: 1, PublicationComplete: true, Progress: workexecution.Progress{Succeeded: 1},
		Outcome: workexecution.Succeeded, FinishedAt: &finished, RetainUntil: &retained,
	}
	encoded, err := workqueue.EncodeTask(fetch)
	if err != nil {
		t.Fatal(err)
	}
	settled.Mutations = append(settled.Mutations, keyvalue.Mutation{
		Type: keyvalue.MutationPut, Key: workqueue.TaskKey(fetch.ID), Value: encoded,
	})
	if result, err := queue.Commit(ctx, settled); err != nil || !result.Succeeded {
		t.Fatalf("settle Fetch: %v", err)
	}
	deploy := workexecution.Task{
		Action:   workexecution.ActionDeploy,
		Scope:    scope,
		TargetID: serviceID,
		After:    []string{fetch.ID},
	}
	selected := hostplacement.Snapshot{Identity: executor, ReadRevision: store.revision}
	localID, guards, err := service.readRemoteGitFetch(ctx, deploy, predecessor, selected, image, store.revision)
	if err != nil || localID != configDigest || len(guards) != 3 {
		t.Fatalf("exact settled Fetch did not authorize Deploy: %v", err)
	}
	selected.Identity.Generation++
	if _, _, err := service.readRemoteGitFetch(ctx, deploy, predecessor, selected, image, store.revision); err == nil {
		t.Fatal("unrelated executor accepted the old Git Fetch")
	}
	selected.Identity = executor
	otherScope := deploy
	otherScope.Scope.EnvironmentID = ids.New(ids.KindEnvironment)
	if _, _, err := service.readRemoteGitFetch(ctx, otherScope, predecessor, selected, image, store.revision); err == nil {
		t.Fatal("another Environment accepted the Git Fetch")
	}
	predecessor.ServingReleaseID = ids.New(ids.KindDeployment)
	if _, _, err := service.readRemoteGitFetch(ctx, deploy, predecessor, selected, image, store.revision); err == nil {
		t.Fatal("newer incumbent accepted the old Git Fetch")
	}
}
