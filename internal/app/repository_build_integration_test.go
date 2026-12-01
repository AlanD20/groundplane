package app

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/repositorybuild"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestRepositoryBuildPublishesOneNativeTaskAndExactGraph(t *testing.T) {
	ctx := t.Context()
	fixture := newNativeVolumeFixture(t)
	store := &repositoryBuildStore{nativeVolumeStore: fixture.store}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	repository, err := gitdelivery.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	source := repositoryBuildGitHub{commit: strings.Repeat("a", 40)}
	releases := repositoryBuildReleasePolicy{hostID: ids.New(ids.KindHost)}
	delivery, err := gitdelivery.NewService(repository, source, repositoryBuildAccess{}, releases)
	if err != nil {
		t.Fatal(err)
	}
	protector, ciphertext := manualJourneyEncryptedValue(t, "repository-build-intent")
	defer clear(ciphertext)
	intents, err := requestidempotency.NewCoordinator(protector)
	if err != nil {
		t.Fatal(err)
	}
	replays, err := etcd.NewIdempotencyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	submitter, err := newAcceptedActions(store, protector, queue, replays, intents)
	if err != nil {
		t.Fatal(err)
	}
	builds, err := repositorybuild.New(submitter, intents, replays, delivery, store, repositoryBuildReady{})
	if err != nil {
		t.Fatal(err)
	}
	delivery.ConfigureManagedBuilds(builds)
	target := gitdelivery.Target{
		TenantID: ids.New(ids.KindTenant), ProjectID: ids.New(ids.KindProject),
		EnvironmentID: fixture.environmentID, ServiceID: ids.New(ids.KindService),
	}
	binding := gitdelivery.Binding{
		Target: target, ConnectionID: ids.New(githubconnection.IDKind), ConnectionScopeKind: ids.KindEnvironment,
		ConnectionScopeID: target.EnvironmentID, ConnectionGeneration: 1, InstallationID: 1, RepositoryID: 1,
		BuildMode: gitdelivery.BuildManaged, Branch: "main", Dockerfile: "services/web/Dockerfile", BuildContext: "services/web",
		BuildTarget: "production", BuildArgs: map[string]string{"APP_ENV": "production"},
	}
	if _, err := delivery.Bind(ctx, binding, 0); err != nil {
		t.Fatal(err)
	}
	run, err := delivery.Begin(ctx, target.ServiceID, gitdelivery.StartInput{IdempotencyKey: "repository-build-0001"})
	if err != nil {
		t.Fatal(err)
	}
	run, err = delivery.Advance(ctx, run.ID)
	if err != nil || run.Phase != gitdelivery.Building || ids.Validate(ids.KindTask, run.BuildTaskID) != nil {
		t.Fatalf("native repository Build acceptance: %s %v", run.Phase, err)
	}
	preparations, err := taskdependencies.NewPreparations(
		queue,
		[]taskdependencies.Registration{builds.Accepted()},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := preparations.Advance(ctx, run.BuildTaskID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	task, revision, err := queue.ReadTask(ctx, run.BuildTaskID, 0)
	if err != nil || task.Task.Action != workexecution.ActionBuild || task.Task.ExpectedItems != 1 ||
		task.Task.TargetID != target.ServiceID || !task.Task.PublicationComplete {
		t.Fatalf("native repository Build Task graph was not published: %+v %v", task.Task.Progress, err)
	}
	page, err := queue.ListWork(ctx, task.Task.ID, "", 2, revision)
	if err != nil || len(page.Items) != 1 || page.Items[0].Item.Operation != workexecution.RepositoryBuild ||
		page.Items[0].Item.Input == nil || *page.Items[0].Item.Input != task.Task.Intent {
		t.Fatalf("repository Build Work does not match the captured Task: %v", err)
	}
	replayed, err := delivery.Begin(
		ctx,
		target.ServiceID,
		gitdelivery.StartInput{IdempotencyKey: "repository-build-0001"},
	)
	if err != nil || replayed.ID != run.ID || replayed.BuildTaskID != run.BuildTaskID {
		t.Fatalf("repository Build created another Task on replay: %v", err)
	}
	finishRepositoryBuild(t, queue, builds, run.BuildTaskID)
	advanced, err := delivery.Advance(ctx, run.ID)
	if err != nil || advanced.Phase != gitdelivery.FetchPending || advanced.ImageDigest != repositoryBuildTestDigest {
		t.Fatalf("verified repository Build did not reach Fetch: %s %v", advanced.Phase, err)
	}
}

func finishRepositoryBuild(t *testing.T, queue *workqueue.Repository, builds *repositorybuild.Service, taskID string) {
	t.Helper()
	ctx := t.Context()
	commit := func(change workqueue.Change) {
		t.Helper()
		result, err := queue.Commit(ctx, change)
		if err != nil || !result.Succeeded {
			t.Fatalf("publish Controller registration: %v", err)
		}
	}
	const operation = workexecution.RepositoryBuild
	pl := workexecution.Placement{Executor: workexecution.Controller}
	previous, err := queue.ReadExecutor(ctx, pl)
	if err != nil {
		t.Fatal(err)
	}
	registration, registered, err := workqueue.PrepareRegistration(previous, workqueue.ExecutorRecord{
		Identity: workexecution.Identity{Executor: workexecution.Controller}, Capacity: 1,
		Operations: []workexecution.Operation{operation},
	})
	if err != nil {
		t.Fatal(err)
	}
	commit(registration)
	previous, err = queue.ReadExecutor(ctx, pl)
	if err != nil {
		t.Fatal(err)
	}
	availability, err := workqueue.PrepareAvailability(previous, registered.Identity, true, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	commit(availability)
	forward := workdispatch.NewForwardGate()
	scheduler, err := workdispatch.NewScheduler(queue, forward, []workdispatch.Registration{
		{Operation: operation, Executor: workexecution.Controller, Owner: builds},
	})
	if err != nil {
		t.Fatal(err)
	}
	swept, err := scheduler.Schedule(ctx, registered.Identity, "", time.Now().UTC())
	if err != nil || len(swept.Issues) != 0 {
		t.Fatalf("repository Build scheduling: %v, %v", err, swept.Issues)
	}
	controller, err := workdispatch.NewControllerExecutor(queue, forward, []workdispatch.ControllerRegistration{
		{Operation: operation, Owner: builds},
	})
	if err != nil {
		t.Fatal(err)
	}
	running, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	done, issues := make(chan error, 1), make(chan workdispatch.Issue, 1)
	go func() {
		done <- controller.Run(running, registered.Identity, 100*time.Millisecond, func(issue workdispatch.Issue) {
			select {
			case issues <- issue:
			default:
			}
		})
	}()
	defer func() { cancel(); <-done }()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := queue.ReadFinishedWork(running, taskID); err == nil {
			break
		}
		select {
		case issue := <-issues:
			t.Fatal(issue.Err)
		case <-running.Done():
			t.Fatal("repository Build did not settle")
		case <-ticker.C:
		}
	}
	completions, err := workdispatch.NewCompletions(queue, []workdispatch.CompletionRegistration{
		{Action: workexecution.ActionBuild, Operation: operation, Owner: builds},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := completions.Finish(ctx, taskID, time.Now().UTC(), time.Hour); err != nil {
		t.Fatal(err)
	}
}

// The Controller worker and polling assertion share the otherwise synchronous
// MVCC fixture. Preserve the same serialization as the real store.
type repositoryBuildStore struct {
	*nativeVolumeStore
	mu sync.RWMutex
}

func (store *repositoryBuildStore) Get(ctx context.Context, key string) (*keyvalue.GetResult, error) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.nativeVolumeStore.Get(ctx, key)
}

func (store *repositoryBuildStore) GetMany(
	ctx context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.nativeVolumeStore.GetMany(ctx, request)
}

func (store *repositoryBuildStore) Range(
	ctx context.Context,
	request keyvalue.RangeRequest,
) (*keyvalue.RangeResult, error) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.nativeVolumeStore.Range(ctx, request)
}

func (store *repositoryBuildStore) Transact(
	ctx context.Context,
	conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.nativeVolumeStore.Transact(ctx, conditions, mutations)
}

type repositoryBuildGitHub struct {
	gitdelivery.GitHub
	commit string
}

func (source repositoryBuildGitHub) ResolveSource(context.Context, gitdelivery.Binding) (string, error) {
	return source.commit, nil
}

type repositoryBuildAccess struct{ gitdelivery.Access }

func (repositoryBuildAccess) Recheck(context.Context, gitdelivery.Binding, int64) ([]keyvalue.Condition, error) {
	return []keyvalue.Condition{{Key: "/v1/test-repository-build-access"}}, nil
}

type repositoryBuildReleasePolicy struct {
	gitdelivery.Releases
	hostID string
}

func (releases repositoryBuildReleasePolicy) Policy(context.Context, gitdelivery.Target) (
	gitdelivery.RolloutPolicy, gitdelivery.Placement, []keyvalue.Condition, error,
) {
	return gitdelivery.RolloutPolicy{Strategy: release.StrategyRecreate, OnFailure: release.OnFailureSwitchBack},
		gitdelivery.Placement{
			HostID: releases.hostID,
		}, []keyvalue.Condition{{Key: "/v1/test-repository-build-placement"}}, nil
}

type repositoryBuildReady struct{ repositorybuild.Executor }

func (repositoryBuildReady) Check(context.Context, gitdelivery.Binding) error { return nil }
func (repositoryBuildReady) Platform(context.Context, gitdelivery.Placement) (string, error) {
	return "linux/amd64", nil
}

const repositoryBuildTestDigest = "sha256:be1b23ef2c1f37f94efa2ac0cfbf3fc6ea5f6b6112fa44282ab74c216dc0e821"

func (repositoryBuildReady) Build(
	context.Context,
	gitdelivery.ManagedBuildInput,
	workexecution.Attempt,
) (string, error) {
	return repositoryBuildTestDigest, nil
}
