package controllerupgrade

import (
	"context"
	"errors"
	"github.com/AlanD20/groundplane/internal/common/taskprogress"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/controller/localagent"

	"github.com/AlanD20/groundplane/pkg/errs"
)

func (coordinator *Coordinator) prepare(
	ctx context.Context, operation *nativeOperation,
	progress Progress,
) (workexecution.Outcome, error) {
	expected := operation.expected
	budget := min(expected.CandidateDeadline().Sub(coordinator.now()), upgrade.DrainTimeoutSeconds*time.Second)
	preparation, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	coordinator.mu.Lock()
	operation.cancel = cancel
	if operation.aborted {
		cancel()
	}
	coordinator.mu.Unlock()
	defer func() {
		coordinator.mu.Lock()
		operation.cancel = nil
		coordinator.mu.Unlock()
	}()
	preparationErr := progress.Run(preparation, "controller_update_prepare", func(ctx context.Context) error {
		return coordinator.validateAndDrain(ctx, operation)
	})
	if preparationErr == nil {
		preparationErr = progress.Run(preparation, "controller_update_stage", func(ctx context.Context) error {
			if coordinator.beforeControllerUpdate != nil {
				if err := coordinator.beforeControllerUpdate(ctx, expected.Manifest); err != nil {
					return err
				}
			}
			if coordinator.qualifiedConsole != nil {
				previous, found, err := coordinator.journal.Current(ctx)
				if err != nil {
					return err
				}
				if found && previous.Phase == upgrade.PhaseHealthy {
					// A newer journal must not replace the only authority that
					// can reopen a previously qualified Console selection.
					if err := coordinator.qualifiedConsole(ctx, previous); err != nil {
						return err
					}
				}
			}
			return coordinator.journal.Prepare(ctx, expected)
		})
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if preparationErr != nil {
		coordinator.logger.Error("native controller update preparation failed", "task_id", expected.TaskID,
			"error", preparationErr)
		journal, found, err := coordinator.current(ctx, operation)
		if err != nil {
			return "", err
		}
		if found {
			if journal.Phase == upgrade.PhaseCancelled {
				return coordinator.settle(operation, workexecution.Cancelled), nil
			}
			// A copy/fsync response may be lost after journal publication.
			// Retain its claim rather than treating the failure as no effect.
			return "", preparationErr
		}
		coordinator.mu.Lock()
		aborted := operation.aborted
		operation.failure = taskprogress.CaptureControllerFailure(preparationErr)
		coordinator.mu.Unlock()
		status := workexecution.Failed
		if aborted {
			status = workexecution.Cancelled
		}
		return coordinator.settle(operation, status), nil
	}
	coordinator.mu.Lock()
	phase := upgrade.PhaseActivating
	if operation.aborted {
		phase = upgrade.PhaseCancelled
	} else if !coordinator.now().Before(expected.CandidateDeadline()) {
		phase = upgrade.PhaseRollingBack
	}
	var err error
	if phase == upgrade.PhaseRollingBack {
		_, err = coordinator.journal.BeginRollback(ctx, expected.TaskID, upgrade.PhasePrepared,
			taskprogress.CaptureControllerFailure(context.DeadlineExceeded))
	} else {
		_, err = coordinator.journal.Advance(ctx, expected.TaskID, upgrade.PhasePrepared, phase)
	}
	coordinator.mu.Unlock()
	if err != nil {
		return "", err
	}
	if phase == upgrade.PhaseCancelled {
		return coordinator.settle(operation, workexecution.Cancelled), nil
	}
	return coordinator.handoff(ctx, operation, progress)
}

func (coordinator *Coordinator) validateAndDrain(ctx context.Context, operation *nativeOperation) error {
	expected := operation.expected
	if err := ctx.Err(); err != nil {
		return err
	}
	if coordinator.process != expected.PreviousController {
		return errs.New(errs.KindStateConflict, "native predecessor process identity changed")
	}
	installed, err := coordinator.journal.Installed(ctx)
	if err != nil {
		return err
	}
	if installed != expected.PreviousController {
		return errs.New(errs.KindStateConflict, "native installed predecessor identity changed")
	}
	manifest, err := coordinator.journal.Inspect(ctx, expected.Release)
	if err != nil {
		return err
	}
	if manifest != expected.Manifest {
		return errs.New(errs.KindStateConflict, "native candidate differs from the Task")
	}
	if err := coordinator.unit.VerifyBootstrap(ctx); err != nil {
		return err
	}
	if err := coordinator.readiness.Ready(ctx); err != nil {
		return err
	}
	agents, err := coordinator.agents.ListHealth(ctx)
	if err != nil {
		return err
	}
	if expected.Agent == nil {
		if len(agents) != 0 {
			return errs.New(errs.KindStateConflict, "native update Agent selection changed")
		}
		return nil
	}
	if len(agents) != 1 || agents[0].Agent.ID != expected.Agent.ID ||
		agents[0].Agent.Generation != expected.Agent.Generation || agents[0].Agent.Image != expected.Agent.Image ||
		agents[0].Agent.Phase != localagent.PhaseReady {
		return errs.New(errs.KindStateConflict, "native update predecessor Agent changed")
	}
	maximum := agents[0].Agent.Config.MaxConcurrentTasks * agents[0].Agent.Config.MaxParallelOperationsPerTask
	deadline := minTime(expected.CandidateDeadline(), coordinator.now().Add(upgrade.DrainTimeoutSeconds*time.Second))
	check := coordinator.work.RequireIdle
	if expected.Manifest.ChannelSchema == coordinator.channelSchema {
		check = coordinator.work.RequireUpgradeReady
		if expected.Agent.Image == expected.Manifest.AgentImage {
			check = coordinator.work.RequireControllerOnlyUpgradeReady
		}
	}
	var occupied error
	for {
		err := check(ctx, expected.Agent.ID, expected.Agent.Generation, maximum)
		if err == nil {
			return nil
		}
		if occupied != nil && errors.Is(err, context.DeadlineExceeded) && ctx.Err() == context.DeadlineExceeded {
			// A read interrupted by the drain deadline cannot supersede the
			// last observed reason that the Agent could not drain.
			return occupied
		}
		if !errors.Is(err, errs.New(errs.KindResourceInUse, "")) || !coordinator.now().Before(deadline) {
			return err
		}
		occupied = err
		if waitErr := waitPass(ctx); waitErr != nil {
			// Once the drain reports occupied work, its admission reason is
			// more useful than the timer that ended the wait.
			if errors.Is(waitErr, context.DeadlineExceeded) {
				return err
			}
			return waitErr
		}
	}
}

func (coordinator *Coordinator) RequestAbort(ctx context.Context, taskID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	operation := coordinator.active
	if operation == nil || operation.expected.TaskID != taskID || operation.settled != "" {
		return nil // Native start/settlement CAS resolves an unstarted or completed race.
	}
	journal, found, err := coordinator.current(ctx, operation)
	if err != nil {
		return err
	}
	if found {
		switch journal.Phase {
		case upgrade.PhasePrepared:
			if _, err := coordinator.journal.Advance(ctx, taskID, upgrade.PhasePrepared, upgrade.PhaseCancelled); err != nil {
				return err
			}
		case upgrade.PhaseCancelled:
		default:
			return nil // Cutover already committed; preserve qualification/recovery.
		}
	}
	operation.aborted = true
	if operation.cancel != nil {
		operation.cancel()
	}
	return nil
}

func minTime(left, right time.Time) time.Time {
	if left.Before(right) {
		return left
	}
	return right
}
