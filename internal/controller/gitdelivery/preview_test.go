package gitdelivery

import (
	"context"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPreviewCapturesVerifiedHeadWithoutReadingMovingBranch(t *testing.T) {
	service, owner, source, store, github := previewTestFixture(t, &testReleases{})
	ctx := t.Context()
	if _, err := service.Begin(ctx, owner.Target.ServiceID, StartInput{IdempotencyKey: "ordinary"}); err == nil {
		t.Fatal("ordinary branch deployment entered a preview-owned Service")
	}
	run, err := service.BeginVerifiedPreview(ctx, source, "pr-preview.release.test", nil)
	if err != nil || run.Commit != source.Commit || run.Phase != Queued {
		t.Fatalf("verified head capture = %+v, %v", run, err)
	}
	replay, err := service.BeginVerifiedPreview(ctx, source, "pr-preview.release.test", nil)
	if err != nil || replay.ID != run.ID {
		t.Fatalf("repeat preview intent changed Run: %+v, %v", replay, err)
	}
	revokePreviewHead(t, store)
	closed, err := service.Advance(ctx, run.ID)
	if err != nil || closed.Phase != Failed || github.dispatches != 0 {
		t.Fatalf("replaced head reached dispatch: phase %s, sends %d, %v", closed.Phase, github.dispatches, err)
	}
}

func TestPreviewRetirementSettlesLostAcceptedFetchBeforeReplacingRun(t *testing.T) {
	native := &previewTestReleases{testReleases: &testReleases{}, fetch: ids.New(ids.KindTask)}
	service, owner, source, store, _ := previewTestFixture(t, native)
	ctx := t.Context()
	run, err := service.BeginVerifiedPreview(ctx, source, "pr-preview.release.first", nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := service.repository.run(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	run.Phase, run.ImageDigest, run.GitHubRunID, run.GitHubRunAttempt, run.GitHubRunnerID = FetchPending, testDigest, 12, 1, 22
	if _, err := service.repository.updateRun(ctx, view, run, nil); err != nil {
		t.Fatal(err)
	}
	close := revokePreviewHead(t, store)
	retired, err := service.RetirePreviewRun(ctx, owner, []keyvalue.Condition{close})
	if err != nil || retired.Settled || native.stops != 1 || native.observed != native.fetch {
		t.Fatalf("pending accepted Fetch was not retained and stopped: %+v, stops %d, %v", retired, native.stops, err)
	}
	current, err := service.PreviewCurrent(ctx, owner)
	if err != nil || current.Run.Phase != FetchPending {
		t.Fatalf("cleanup altered the Run before native settlement: %+v, %v", current, err)
	}
	saved, err := store.Transact(ctx, nil, []keyvalue.Mutation{put(workqueue.TaskKey(native.fetch), []byte("settled"))})
	if err != nil || !saved.Succeeded {
		t.Fatal("could not settle the fixture's native task")
	}
	native.settledRevision = saved.Revision
	retired, err = service.RetirePreviewRun(ctx, owner, []keyvalue.Condition{close})
	if err != nil || !retired.Settled || len(retired.Conditions) == 0 {
		t.Fatalf("exact native settlement did not release Preview retirement: %+v, %v", retired, err)
	}
	final, err := service.PreviewCurrent(ctx, owner)
	if err != nil || final.Run.Phase != Superseded || final.Run.ID != run.ID {
		t.Fatalf("retirement did not preserve the exact Run: %+v, %v", final, err)
	}
}

func previewTestFixture(
	t *testing.T,
	native Releases,
) (*Service, PreviewOwner, PreviewSource, *testStore, *testGitHub) {
	t.Helper()
	ctx := t.Context()
	store := &testStore{revision: 1, entries: make(map[string]keyvalue.KeyValue)}
	github := &testGitHub{}
	service, err := NewService(&Repository{store: store}, github, testAccess{}, native)
	if err != nil {
		t.Fatal(err)
	}
	target := Target{
		TenantID: ids.New(ids.KindTenant), ProjectID: ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
	}
	owner := PreviewOwner{Target: target, PreviewID: strings.Repeat("e", 64), Generation: 1}
	binding := Binding{
		Target: target, ConnectionID: "connection", ConnectionScopeKind: ids.KindProject,
		ConnectionScopeID: target.ProjectID, ConnectionGeneration: 1, InstallationID: 10,
		RepositoryID: 11, WorkflowID: 12, WorkflowRef: "trusted", WorkflowCommit: testCommit,
		Branch: "main", Dockerfile: "Dockerfile", BuildContext: ".", RunnerLabel: "build",
	}
	saved, err := store.Transact(ctx, nil, []keyvalue.Mutation{put("/preview-test/head", []byte("open"))})
	if err != nil || !saved.Succeeded {
		t.Fatalf("seed open head: %+v, %v", saved, err)
	}
	source := PreviewSource{Owner: owner, HeadRevision: 1, Commit: strings.Repeat("c", 40),
		Conditions: []keyvalue.Condition{condition("/preview-test/head", saved.Revision)}}
	if err := service.EnsurePreviewBinding(ctx, owner, binding, source.Conditions); err != nil {
		t.Fatal(err)
	}
	return service, owner, source, store, github
}

func revokePreviewHead(t *testing.T, store *testStore) keyvalue.Condition {
	t.Helper()
	saved, err := store.Transact(t.Context(), nil, []keyvalue.Mutation{put("/preview-test/head", []byte("closed"))})
	if err != nil || !saved.Succeeded {
		t.Fatalf("close the fixture head: %+v, %v", saved, err)
	}
	return condition("/preview-test/head", saved.Revision)
}

type previewTestReleases struct {
	*testReleases
	fetch           string
	observed        string
	stops           int
	settledRevision int64
}

func (native *previewTestReleases) FetchReceipt(context.Context, FetchInput) (string, keyvalue.Condition, error) {
	return native.fetch, keyvalue.Condition{}, nil
}

func (native *previewTestReleases) Task(_ context.Context, input TaskInput) (TaskResult, error) {
	native.observed = input.TaskID
	if native.settledRevision > 0 {
		return TaskResult{State: TaskFailed, SuccessConditions: []keyvalue.Condition{
			condition(workqueue.TaskKey(input.TaskID), native.settledRevision),
		}}, nil
	}
	return TaskResult{State: TaskPending}, nil
}

func (native *previewTestReleases) StopPreviewTask(_ context.Context, _ TaskInput, _ []keyvalue.Condition) error {
	native.stops++
	return nil
}
