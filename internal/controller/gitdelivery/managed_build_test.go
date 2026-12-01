package gitdelivery

import (
	"context"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestManagedBuildWaitsForVerifiedNativeTaskAndApproval(t *testing.T) {
	ctx := t.Context()
	native := &testReleases{fetchID: ids.New(ids.KindTask), deployID: ids.New(ids.KindTask)}
	service, binding, github := testService(t, native)
	binding = managedTestBinding(binding)
	prior, err := service.GetBinding(ctx, binding.ServiceID)
	if err != nil {
		t.Fatal(err)
	}
	builder := &testManagedBuilds{taskID: ids.New(ids.KindTask), loseFirst: true, state: TaskPending}
	service.ConfigureManagedBuilds(builder)
	if _, err := service.Bind(ctx, binding, prior.Revision); err != nil {
		t.Fatal(err)
	}
	run, err := service.Begin(ctx, binding.ServiceID, StartInput{IdempotencyKey: "managed"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Advance(ctx, run.ID); !errs.IsRetryable(err) {
		t.Fatalf("lost native admission returned %v", err)
	}
	advance := func(want Phase) Run {
		t.Helper()
		step, err := service.Advance(ctx, run.ID)
		if err != nil || step.Phase != want {
			t.Fatalf("advance to %s: got %s, %v", want, step.Phase, err)
		}
		return step
	}
	if step := advance(Building); step.BuildTaskID != builder.taskID || len(step.EligibleRunners) != 0 {
		t.Fatal("managed build lost its native receipt or captured a GitHub Runner")
	}
	advance(Building)
	builder.state = TaskSucceeded
	advance(AwaitingApproval)
	if native.fetches != 0 || native.deploys != 0 || github.dispatches != 0 || builder.accepted != 1 {
		t.Fatal("managed delivery bypassed native replay or approval")
	}
	if _, err := service.Approve(ctx, binding.ServiceID, run.ID); err != nil {
		t.Fatal(err)
	}
	for _, phase := range []Phase{Fetching, DeployPending, Deploying, Succeeded} {
		advance(phase)
	}
	if native.input.Digest != testDigest || native.input.ImageRepository != run.ImageRepository() ||
		native.deploys != 1 {
		t.Fatal("the native release lost the verified managed build")
	}
}

func TestManagedBuildStopsBeforeFetchWhenSourceMovesOrBuildFails(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state TaskState
		move  bool
		phase Phase
	}{
		{name: "new source", state: TaskSucceeded, move: true, phase: Superseded},
		{name: "failed image build", state: TaskFailed, phase: Failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			native := &testReleases{}
			service, binding, github := testService(t, native)
			prior, err := service.GetBinding(ctx, binding.ServiceID)
			if err != nil {
				t.Fatal(err)
			}
			binding = managedTestBinding(binding)
			binding.Automatic, binding.RequireApproval = true, false
			service.ConfigureManagedBuilds(&testManagedBuilds{taskID: ids.New(ids.KindTask), state: tc.state})
			snapshot, err := service.Bind(ctx, binding, prior.Revision)
			if err != nil {
				t.Fatal(err)
			}
			run, err := service.ObserveHead(ctx, snapshot, testCommit)
			if err != nil || !run.Automatic {
				t.Fatalf("automatic start: %v", err)
			}
			if step, err := service.Advance(ctx, run.ID); err != nil || step.Phase != Building {
				t.Fatalf("start native build: %s %v", step.Phase, err)
			}
			if tc.move {
				github.commit = strings.Repeat("d", 40)
			}
			step, err := service.Advance(ctx, run.ID)
			if err != nil || step.Phase != tc.phase || native.fetches != 0 || native.deploys != 0 {
				t.Fatalf("failed or superseded build reached release: %s %v", step.Phase, err)
			}
		})
	}
}

func managedTestBinding(binding Binding) Binding {
	binding.BuildMode = BuildManaged
	binding.WorkflowID, binding.WorkflowRef, binding.WorkflowCommit, binding.RunnerLabel = 0, "", "", ""
	binding.BuildTarget = "production"
	binding.BuildArgs = map[string]string{"NODE_ENV": "production"}
	return binding
}

type testManagedBuilds struct {
	taskID    string
	loseFirst bool
	state     TaskState
	accepted  int
}

func (*testManagedBuilds) Check(context.Context, Binding) error { return nil }
func (*testManagedBuilds) Platform(context.Context, Placement) (string, error) {
	return "linux/amd64", nil
}

func (builder *testManagedBuilds) Submit(_ context.Context, input ManagedBuildInput) (string, error) {
	if len(input.Authority) == 0 {
		return "", errs.New(errs.KindInternal, "missing build authority")
	}
	if builder.accepted == 0 {
		builder.accepted++
		if builder.loseFirst {
			return "", errs.New(errs.KindRequestUnavailable, "response lost")
		}
	}
	return builder.taskID, nil
}

func (builder *testManagedBuilds) Observe(
	_ context.Context,
	input ManagedBuildInput,
	taskID string,
) (ManagedBuildResult, error) {
	return ManagedBuildResult{
		TaskID: taskID, RequestID: input.RequestID, SourceCommit: input.SourceCommit,
		ImageRepository: input.ImageRepository, ImageDigest: testDigest, State: builder.state,
		ResultConditions: []keyvalue.Condition{{Key: "/v1/test-managed-build-receipt"}},
	}, nil
}
