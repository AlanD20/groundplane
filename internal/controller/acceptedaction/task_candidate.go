package acceptedaction

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type taskCandidateContextKey struct{}

// WithTaskCandidateRecorder binds a private caller's recording step to one
// operator submission. A matching candidate is recorded before publication.
func WithTaskCandidateRecorder(ctx context.Context, expectedKey string, expectedAction workexecution.Action,
	record func(context.Context, workexecution.Task) error,
) context.Context {
	verifyAndRecord := func(ctx context.Context, key string, task workexecution.Task) error {
		if record == nil || key != expectedKey || task.Action != expectedAction ||
			task.Actor != workexecution.OperatorActor {
			return errs.New(errs.KindStateConflict, "Task candidate differs from the authorized submission")
		}
		if err := record(ctx, workexecution.CloneTask(task)); err != nil {
			return err
		}
		return ctx.Err()
	}
	return context.WithValue(ctx, taskCandidateContextKey{}, verifyAndRecord)
}

func recordTaskCandidate(ctx context.Context, locatorKey string, task workexecution.Task) error {
	recorder, ok := ctx.Value(taskCandidateContextKey{}).(func(context.Context, string, workexecution.Task) error)
	if !ok {
		return nil
	}
	return recorder(ctx, locatorKey, task)
}
