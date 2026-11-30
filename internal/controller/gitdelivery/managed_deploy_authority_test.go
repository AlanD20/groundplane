package gitdelivery

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestManagedDeployRequiresLinkedTaskAndFencesScopedEffects(t *testing.T) {
	ctx := t.Context()
	native := &testReleases{}
	service, binding, _ := testService(t, native)
	store := service.repository.store.(*testStore)
	run, err := service.Begin(ctx, binding.ServiceID, StartInput{IdempotencyKey: "managed-deploy"})
	if err != nil {
		t.Fatal(err)
	}
	run.Placement = Placement{
		HostID: ids.New(ids.KindHost), ServingReleaseID: ids.New(ids.KindDeployment), Remote: true,
	}
	run.Policy.Strategy = release.StrategyRecreate
	run.GitHubRunID, run.GitHubRunAttempt, run.GitHubRunnerID = 123, 1, 22
	run.Phase, run.ImageDigest, run.FetchTaskID = DeployPending, testDigest, ids.New(ids.KindTask)
	raw, err := recordcodec.Encode(runKind, run)
	if err != nil {
		t.Fatal(err)
	}
	placement, err := recordcodec.Encode(
		placementKind,
		placementRecord{run.ID, binding.Target, run.Placement},
	)
	if err != nil {
		t.Fatal(err)
	}
	lock := lockKey(binding.ServiceID)
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{
		put(runKey(run.ID), raw), put(placementKey(run.ID), placement), put(lock, []byte(run.ID)),
	}); err != nil {
		t.Fatal(err)
	}
	input := ManagedDeployAuthority{
		Target: binding.Target, Placement: run.Placement, RequestID: run.ID, TaskID: ids.New(ids.KindTask),
		FetchTaskID: run.FetchTaskID, Image: run.ImageRepository() + "@" + run.ImageDigest,
	}
	if guards, err := service.AuthorizeManagedDeploy(ctx, input, store.revision); err == nil ||
		len(guards) != 0 {
		t.Fatal("pending run without a receipt authorized effects")
	}
	native.deployID = input.TaskID
	pendingGuards, err := service.AuthorizeManagedDeploy(ctx, input, store.revision)
	if kind, _ := errs.KindOf(err); kind != errs.KindExecutionWriteContention ||
		len(pendingGuards) != 0 {
		t.Fatalf("admitted Task must wait for receipt linkage without effects: %v", err)
	}
	run.Phase, run.DeployTaskID = Deploying, native.deployID
	raw, err = recordcodec.Encode(runKind, run)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{put(runKey(run.ID), raw)}); err != nil {
		t.Fatal(err)
	}

	for _, change := range []func(*ManagedDeployAuthority){
		func(input *ManagedDeployAuthority) { input.TaskID = ids.New(ids.KindTask) },
		func(input *ManagedDeployAuthority) { input.FetchTaskID = ids.New(ids.KindTask) },
		func(input *ManagedDeployAuthority) { input.Placement.HostID = ids.New(ids.KindHost) },
		func(input *ManagedDeployAuthority) { input.Placement.ServingReleaseID = ids.New(ids.KindDeployment) },
		func(input *ManagedDeployAuthority) { input.Target.EnvironmentID = ids.New(ids.KindEnvironment) },
		func(input *ManagedDeployAuthority) { input.Image = run.ImageRepository() },
	} {
		incorrect := input
		change(&incorrect)
		if guards, err := service.AuthorizeManagedDeploy(ctx, incorrect, store.revision); err == nil ||
			len(guards) != 0 {
			t.Fatalf("different native Work received forward authority: %#v", incorrect)
		}
	}
	guards, err := service.AuthorizeManagedDeploy(ctx, input, store.revision)
	if err != nil {
		t.Fatalf("linked Task lacks forward authority: %v", err)
	}
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{put(lock, []byte(ids.New(ids.KindOperation)))}); err != nil {
		t.Fatal(err)
	}
	result, err := store.Transact(
		ctx,
		guards,
		[]keyvalue.Mutation{put("/test/forward-effect", []byte("stale"))},
	)
	if err != nil || result.Succeeded {
		t.Fatalf("forward authority survived a change to the activation owner: %v", err)
	}
}
