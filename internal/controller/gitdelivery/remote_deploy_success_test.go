package gitdelivery

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func TestRemoteDeploySuccessRequiresAppliedEdgeEvidence(t *testing.T) {
	service, _, _ := testService(t, &testReleases{})
	store := service.repository.store.(*testStore)
	const edgeKey = "/v1/test-applied-edge"
	ctx := t.Context()
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{put(edgeKey, []byte("successor"))}); err != nil {
		t.Fatal(err)
	}
	result := TaskResult{ReleaseID: ids.New(ids.KindDeployment), SuccessRevision: store.revision}
	if _, err := service.remoteDeploySuccessConditions(ctx, result); err == nil {
		t.Fatal("remote success accepted a Release without verified edge authority")
	}
	result.SuccessConditions = []keyvalue.Condition{condition(edgeKey, store.revision)}
	if guards, err := service.remoteDeploySuccessConditions(ctx, result); err != nil || len(guards) != 1 {
		t.Fatalf("remote success lost its edge fence: %v", err)
	}
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{put(edgeKey, []byte("changed"))}); err != nil {
		t.Fatal(err)
	}
	result.SuccessRevision = store.revision
	if _, err := service.remoteDeploySuccessConditions(ctx, result); err == nil {
		t.Fatal("remote success accepted an edge result from a different revision")
	}
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{put("/v1/deleted", []byte("revoked"))}); err != nil {
		t.Fatal(err)
	}
	result.SuccessRevision = store.revision
	result.SuccessConditions = []keyvalue.Condition{condition(edgeKey, store.lookup(edgeKey).ModRevision)}
	if _, err := service.remoteDeploySuccessConditions(ctx, result); err != nil {
		t.Fatalf("revocation after the effect prevented durable result accounting: %v", err)
	}
}

func TestRemoteDeploySuccessCommitsEdgeHoldReleaseWithRun(t *testing.T) {
	ctx := t.Context()
	service, binding, _ := testService(t, &testReleases{})
	store := service.repository.store.(*testStore)
	run, err := service.Begin(ctx, binding.ServiceID, StartInput{IdempotencyKey: "remote-cutover"})
	if err != nil {
		t.Fatal(err)
	}
	run.Placement = Placement{
		HostID:           ids.New(ids.KindHost),
		ServingReleaseID: ids.New(ids.KindDeployment),
		Remote:           true,
	}
	run.GitHubRunID, run.GitHubRunAttempt, run.GitHubRunnerID = 123, 1, 22
	run.Phase, run.ImageDigest = Deploying, testDigest
	run.FetchTaskID, run.DeployTaskID = ids.New(ids.KindTask), ids.New(ids.KindTask)
	encodedRun, err := recordcodec.Encode(runKind, run)
	if err != nil {
		t.Fatal(err)
	}
	encodedPlacement, err := recordcodec.Encode(placementKind, placementRecord{run.ID, binding.Target, run.Placement})
	if err != nil {
		t.Fatal(err)
	}
	const edgeKey = "/v1/test-git-edge-hold"
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{
		put(runKey(run.ID), encodedRun), put(placementKey(run.ID), encodedPlacement),
		put(lockKey(binding.ServiceID), []byte(run.ID)), put(edgeKey, []byte("held")),
	}); err != nil {
		t.Fatal(err)
	}
	result := TaskResult{
		ReleaseID: ids.New(ids.KindDeployment), SuccessRevision: store.revision,
		SuccessConditions: []keyvalue.Condition{condition(edgeKey, store.revision)},
		SuccessMutations:  []keyvalue.Mutation{put(edgeKey, []byte("released"))},
	}
	input := TaskInput{
		Kind: TaskDeploy, Target: binding.Target, Placement: run.Placement,
		TaskID: ids.New(ids.KindTask), RequestID: run.ID, FetchTaskID: run.FetchTaskID,
		ImageRepository: run.ImageRepository(), Digest: run.ImageDigest,
	}
	if _, err := service.PrepareGitRefreshRunFinish(ctx, input, result); err == nil {
		t.Fatal("different native Task could prepare Git success")
	}
	input.TaskID = run.DeployTaskID
	change, err := service.PrepareGitRefreshRunFinish(ctx, input, result)
	if err != nil || len(change.Mutations) == 0 || string(store.lookup(edgeKey).Value) != "held" {
		t.Fatalf("native completion preparation wrote the edge outside its transaction: %v", err)
	}
	const nativeOutcomeKey = "/v1/test-native-outcome"
	change.Mutations = append(change.Mutations, put(nativeOutcomeKey, []byte("succeeded")))
	committed, err := store.Transact(ctx, change.Conditions, change.Mutations)
	if err != nil || !committed.Succeeded {
		t.Fatalf("remote cutover failed to commit: %v", err)
	}
	completed, err := service.Get(ctx, binding.ServiceID, run.ID)
	if err != nil || completed.Phase != Succeeded || completed.ReleaseID != result.ReleaseID {
		t.Fatalf("remote cutover failed to commit: phase %s, error %v", completed.Phase, err)
	}
	savedRun, edge := store.lookup(runKey(run.ID)), store.lookup(edgeKey)
	if savedRun.ModRevision != edge.ModRevision || savedRun.ModRevision != store.lookup(nativeOutcomeKey).ModRevision ||
		string(edge.Value) != "released" ||
		store.lookup(lockKey(binding.ServiceID)) != nil {
		t.Fatal("Git success and edge thaw did not commit together")
	}
}
