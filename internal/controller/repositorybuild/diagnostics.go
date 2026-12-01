package repositorybuild

import (
	"context"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/executiondiagnostics"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type buildStage struct {
	key, name, expected, succeeded, failed string
}

var retrieveBuildSource = buildStage{
	key:       "repository_build_source",
	name:      "Retrieve repository source",
	expected:  "Retrieve and validate the captured commit archive.",
	succeeded: "The captured commit is ready in the private build workspace.",
	failed:    "Groundplane could not retrieve or validate the captured commit.",
}

var executeImageBuild = buildStage{
	key:       "repository_build_execute",
	name:      "Build image",
	expected:  "Build the Dockerfile and capture the OCI output in isolation.",
	succeeded: "The isolated builder produced the OCI image archive.",
	failed:    "The isolated build did not produce an image archive.",
}

var publishBuildImage = buildStage{
	key:       "repository_build_publish",
	name:      "Publish image",
	expected:  "Verify the OCI image and publish its manifest by digest.",
	succeeded: "The managed registry returned the exact image manifest.",
	failed:    "Groundplane could not publish or verify the image in the managed registry.",
}

type buildObserver struct {
	repository *executiondiagnostics.Repository
	attempt    workexecution.Attempt
	sequence   uint64
	lost       bool
}

func (observer *buildObserver) run(
	ctx context.Context,
	definition buildStage,
	action func(context.Context) error,
) error {
	started := time.Now().UTC()
	stage := workexecution.Stage{
		Key: definition.key, Name: definition.name, Expected: definition.expected,
		State: workexecution.StageRunning, StartedAt: &started,
	}
	observer.record(ctx, stage, started)
	executionErr := action(ctx)
	finished := time.Now().UTC()
	stage.FinishedAt = &finished
	stage.State, stage.Observed = workexecution.StageSucceeded, definition.succeeded
	if executionErr != nil {
		stage.State, stage.Observed = workexecution.StageFailed, definition.failed
		kind, ok := errs.KindOf(executionErr)
		if !ok {
			kind = errs.KindInternal
		}
		stage.FailureCode = string(errs.New(kind, "").ToProblem().Code)
	}
	observer.record(ctx, stage, finished)
	return executionErr
}

func (observer *buildObserver) record(ctx context.Context, stage workexecution.Stage, at time.Time) {
	if observer.lost {
		return
	}
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	attempt := observer.attempt
	if err := observer.repository.Report(bounded, attempt.TaskID, attempt.WorkItemID, attempt.ID,
		attempt.Executor, observer.sequence+1, stage, at); err != nil {
		observer.lost = true
		slog.WarnContext(ctx, "repository build execution diagnostics incomplete",
			"task_id", attempt.TaskID, "attempt_id", attempt.ID)
		loss, finish := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer finish()
		if err := observer.repository.MarkIncomplete(loss, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor); err != nil {
			slog.WarnContext(ctx, "unable to persist repository build diagnostic loss", "attempt_id", attempt.ID)
		}
		return
	}
	observer.sequence++
}
