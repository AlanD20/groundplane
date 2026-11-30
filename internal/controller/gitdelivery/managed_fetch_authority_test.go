package gitdelivery

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func TestManagedFetchRequiresApprovedCurrentRunAndExactNativeTask(t *testing.T) {
	ctx := t.Context()
	service, binding, _ := testService(t, &testReleases{})
	run, err := service.Begin(ctx, binding.ServiceID, StartInput{IdempotencyKey: "managed"})
	if err != nil {
		t.Fatal(err)
	}
	store := service.repository.store.(*testStore)
	run.Placement = Placement{
		HostID: ids.New(ids.KindHost), ServingReleaseID: ids.New(ids.KindDeployment), Remote: true,
	}
	run.GitHubRunID, run.GitHubRunAttempt, run.GitHubRunnerID = 123, 1, 22
	run.ImageDigest = testDigest
	placement, err := recordcodec.Encode(placementKind, placementRecord{run.ID, binding.Target, run.Placement})
	if err != nil {
		t.Fatal(err)
	}
	run.Phase = AwaitingApproval
	raw, err := recordcodec.Encode(runKind, run)
	if err != nil {
		t.Fatal(err)
	}
	placementEntry := put(placementKey(run.ID), placement)
	runEntry := put(runKey(run.ID), raw)
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{placementEntry, runEntry}); err != nil {
		t.Fatal(err)
	}
	input := ManagedFetchAuthority{Target: binding.Target, Placement: run.Placement, RequestID: run.ID,
		Image: run.ImageRepository() + "@" + run.ImageDigest}
	if _, err := service.AuthorizeManagedFetch(ctx, input, store.revision); err == nil {
		t.Fatal("unapproved build was authorized")
	}
	run.Phase, run.FetchTaskID = Fetching, ids.New(ids.KindTask)
	raw, err = recordcodec.Encode(runKind, run)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{put(runKey(run.ID), raw)}); err != nil {
		t.Fatal(err)
	}
	input.TaskID = ids.New(ids.KindTask)
	if _, err := service.AuthorizeManagedFetch(ctx, input, store.revision); err == nil {
		t.Fatal("foreign Fetch Task was authorized")
	}
	input.TaskID = run.FetchTaskID
	guards, err := service.AuthorizeManagedFetch(ctx, input, store.revision)
	if err != nil || len(guards) != 5 {
		t.Fatalf("exact approved Fetch lacks its live guards: %v", err)
	}
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{put("/v1/deleted", []byte("revoked"))}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.AuthorizeManagedFetch(ctx, input, store.revision); err == nil {
		t.Fatal("revoked connection or Service authority was accepted")
	}
}
