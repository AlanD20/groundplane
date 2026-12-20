package backingprovisionwork

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func FailureKey(evidenceID string) string {
	return "/v1/execution/backing-provision/failures/" + evidenceID
}

func (repository *Repository) ReadFailure(
	ctx context.Context,
	view workqueue.ResumeView,
) (backingprovision.Failure, []byte, error) {
	attempt := view.Attempt.Attempt
	if attempt.FinishedAt == nil || attempt.Result == nil || attempt.Direction != workexecution.Forward ||
		attempt.Outcome == workexecution.Succeeded {
		return backingprovision.Failure{}, nil, invalid("backing creation has no saved failed forward receipt")
	}
	input, _, err := repository.Load(ctx, view.Work)
	if err != nil {
		return backingprovision.Failure{}, nil, err
	}
	defer clear(input.Wire)
	key := FailureKey(attempt.Result.ID)
	read, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: view.Work.ReadRevision},
	)
	if err != nil {
		return backingprovision.Failure{}, nil, err
	}
	if read == nil || read.ReadRevision != view.Work.ReadRevision || len(read.Values) != 1 || read.Values[0] == nil {
		return backingprovision.Failure{}, nil, invalid("backing creation failed attempt lost its exact failure record")
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value.Key != key || value.ModRevision <= 0 || value.ModRevision > view.Work.ReadRevision {
		return backingprovision.Failure{}, nil, invalid("backing creation failure record revision is invalid")
	}
	var failure backingprovision.Failure
	if input.Managed != nil {
		plan, _, planErr := input.ManagedPostgresProcedure()
		if planErr != nil {
			return backingprovision.Failure{}, nil, planErr
		}
		failure, err = backingprovision.DecodeManagedPostgresFailure(attempt, plan, value.Value, *attempt.Result)
	} else {
		procedure, procedureErr := input.Procedure()
		if procedureErr != nil {
			return backingprovision.Failure{}, nil, procedureErr
		}
		layout, layoutErr := backingprovision.CaptureLayout(attempt, procedure)
		if layoutErr != nil {
			return backingprovision.Failure{}, nil, layoutErr
		}
		failure, err = backingprovision.DecodeFailure(attempt, layout, value.Value, *attempt.Result)
	}
	if err != nil {
		return backingprovision.Failure{}, nil, err
	}
	if input.Managed != nil {
		saved, current := failure.Checkpoint, view.Checkpoint.Record
		if (saved == nil) != (current == nil) || saved != nil && *saved != *current {
			return backingprovision.Failure{}, nil, invalid(
				"Managed PostgreSQL failure lost its exact installation checkpoint",
			)
		}
	}
	if !failure.RecordedAt.Equal(*attempt.FinishedAt) {
		return backingprovision.Failure{}, nil, invalid(
			"backing creation failed receipt has different completion timing",
		)
	}
	return failure, append([]byte(nil), value.Value...), nil
}

// PrepareFailure retains the Controller's own last checkpoint and primary
// outcome. A started helper requires separate quiescence/inspection; neither
// a failed healthcheck nor a deadline proves external execution has ended.
func (repository *Repository) PrepareFailure(ctx context.Context, view workqueue.ResumeView,
	reason backingprovision.FailureReason, at time.Time,
) (workqueue.Change, workexecution.Input, error) {
	if !view.ActiveAttempt || view.Attempt.Attempt.Direction != workexecution.Forward ||
		view.Attempt.Attempt.FinishedAt != nil {
		return workqueue.Change{}, workexecution.Input{}, invalid(
			"backing creation failure requires its actual active forward attempt",
		)
	}
	input, guard, err := repository.Load(ctx, view.Work)
	if err != nil {
		return workqueue.Change{}, workexecution.Input{}, err
	}
	defer clear(input.Wire)
	failure := backingprovision.Failure{AttemptID: view.Attempt.Attempt.ID, Input: view.Attempt.Attempt.Input,
		Reason: reason, Checkpoint: view.Checkpoint.Record, RecordedAt: at.UTC()}
	if input.Managed != nil {
		plan, _, err := input.ManagedPostgresProcedure()
		if err != nil {
			return workqueue.Change{}, workexecution.Input{}, err
		}
		progress, err := repository.loadManagedPostgresProgress(ctx, view, plan)
		if err != nil {
			return workqueue.Change{}, workexecution.Input{}, err
		}
		value, evidence, err := backingprovision.EncodeManagedPostgresFailure(view.Attempt.Attempt, plan, failure)
		if err != nil {
			return workqueue.Change{}, workexecution.Input{}, err
		}
		defer clear(value)
		// Start alone cannot change the host. A consumed effect grant,
		// even without a receipt, retains claims until cleanup is verified.
		return repository.prepareFailureSettlement(ctx, view, input, failure, value, evidence,
			progress.Progress.Sequence() == 0, []keyvalue.Condition{guard, progress.Guard},
			view.Work.Task.Task.Deadline.Sub(view.Work.Task.Task.CreatedAt), at)
	}
	procedure, err := input.Procedure()
	if err != nil {
		return workqueue.Change{}, workexecution.Input{}, err
	}
	layout, err := backingprovision.CaptureLayout(view.Attempt.Attempt, procedure)
	if err != nil {
		return workqueue.Change{}, workexecution.Input{}, err
	}
	if _, err := repository.LoadProgress(ctx, view); err != nil {
		return workqueue.Change{}, workexecution.Input{}, err
	}
	value, evidence, err := backingprovision.EncodeFailure(view.Attempt.Attempt, layout, failure)
	if err != nil {
		return workqueue.Change{}, workexecution.Input{}, err
	}
	defer clear(value)
	return repository.prepareFailureSettlement(ctx, view, input, failure, value, evidence,
		view.Attempt.Attempt.StartedAt == nil, []keyvalue.Condition{guard},
		procedure.Deadline.AsTime().Sub(procedure.CreatedAt.AsTime()), at)
}

func (repository *Repository) prepareFailureSettlement(
	ctx context.Context,
	view workqueue.ResumeView,
	input Input,
	failure backingprovision.Failure,
	value []byte,
	evidence workexecution.Input,
	effectsSettled bool,
	guards []keyvalue.Condition,
	budget time.Duration,
	at time.Time,
) (workqueue.Change, workexecution.Input, error) {
	completion, err := workqueue.NewRepository(repository.store)
	if err != nil {
		return workqueue.Change{}, workexecution.Input{}, err
	}
	request, err := completion.ReadCompletionAt(ctx, view)
	if !view.CanSettleResult() && failure.Reason == backingprovision.Interrupted {
		request, err = completion.ReadInterruptedAt(ctx, view, workexecution.BackingProvision)
	}
	if err != nil {
		return workqueue.Change{}, workexecution.Input{}, err
	}
	outcome := workexecution.Failed
	if view.Work.Task.Task.Stop != nil {
		outcome = view.Work.Task.Task.Stop.Outcome
	} else if view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	request.At = at
	request.Result = workexecution.Completion{
		Outcome:        outcome,
		Evidence:       evidence,
		EffectsSettled: effectsSettled,
	}
	var change workqueue.Change
	if request.Result.EffectsSettled {
		change, err = workqueue.PrepareCompletion(request)
	} else {
		// This first bounded cleanup only restores the captured absent
		// runtime. It does not replay the hook or retry failed cleanup.
		change, err = workqueue.PrepareCompletionWithRecovery(request, at.Add(budget))
	}
	if err != nil {
		return workqueue.Change{}, workexecution.Input{}, err
	}
	key := FailureKey(evidence.ID)
	change.Conditions = append(change.Conditions, guards...)
	change.Conditions = append(
		change.Conditions,
		keyvalue.Condition{Key: key},
		keyvalue.Condition{
			Key:         workqueue.CheckpointKey(view.Attempt.Attempt.ID),
			ModRevision: view.Checkpoint.Revision,
		},
		keyvalue.Condition{
			Key:         workqueue.ExecutorKey(view.Attempt.Attempt.Executor),
			ModRevision: view.ExecutorRevision,
		},
	)
	change.Mutations = append(
		change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: append([]byte(nil), value...)},
	)
	if request.Result.EffectsSettled {
		directories, err := repository.prepareDirectoryState(ctx, view.Work, input, false)
		if err != nil {
			keyvalue.ClearMutationValues(change.Mutations)
			return workqueue.Change{}, workexecution.Input{}, err
		}
		change.Conditions = append(change.Conditions, directories.Conditions...)
		change.Mutations = append(change.Mutations, directories.Mutations...)
	}
	return change, evidence, nil
}
