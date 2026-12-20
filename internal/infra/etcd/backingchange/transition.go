package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PreparedGrant struct {
	Change         workqueue.Change
	Effect         change.Effect
	ReplayRevision int64
}

type PreparedReceipt struct {
	Change         workqueue.Change
	ReplayRevision int64
}

// PrepareGrant joins a forward effect to its running native attempt and claimed
// resources. A nonzero ReplayRevision identifies a previously committed grant.
// Reconnect inspects that effect without executing it again from scratch.
func (repository *Repository) PrepareGrant(ctx context.Context, ref AttemptRef, revision int64,
	sequence uint64, at time.Time,
) (PreparedGrant, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PreparedGrant{}, err
	}
	task, item, attempt := loaded.view.Work.Task.Task, loaded.view.Work.Item.Item, loaded.view.Attempt.Attempt
	if err := loaded.validateRunning(at); err != nil {
		return PreparedGrant{}, err
	}
	if task.Stop != nil || item.ForwardRevoked || !at.Before(task.Deadline) || !at.Before(attempt.Deadline) {
		return PreparedGrant{}, conflict("native Backing Service work cannot grant another forward effect")
	}
	if sequence != uint64(len(loaded.state.Cutover.Receipts)+1) {
		return PreparedGrant{}, conflict("requested grant does not name the next Backing Service effect")
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, loaded.view)
	if err != nil {
		return PreparedGrant{}, err
	}
	locks, lockRevision, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return PreparedGrant{}, err
	}
	reservations, err := repository.readReservations(ctx, loaded, lockRevision)
	if err != nil {
		return PreparedGrant{}, err
	}
	key := GrantKey(ref.WorkID, sequence)
	hostFence := workqueue.HostForwardFenceKey(attempt.Executor.HostID)
	keys := []string{key, hostFence}
	for _, condition := range loaded.state.OwnerConditions {
		keys = append(keys, condition.Key)
	}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return PreparedGrant{}, err
	}
	defer keyvalue.ClearValues(values)
	if values[1] != nil {
		return PreparedGrant{}, conflict("Backing Service host no longer permits forward work")
	}
	for index, condition := range loaded.state.OwnerConditions {
		if !keyvalue.ConditionMatchesRead(condition, values[index+2]) {
			return PreparedGrant{}, conflict("approved Backing Service owner or desired revision changed")
		}
	}
	guards, err := keyvalue.MergeExactGuards(append(loaded.guards(ref), claims...), loaded.state.OwnerConditions)
	if err != nil {
		return PreparedGrant{}, err
	}
	guards = append(guards,
		keyvalue.Condition{Key: hostFence},
		keyvalue.Condition{Key: workqueue.ExecutorKey(ref.Executor), ModRevision: loaded.view.ExecutorRevision},
	)
	guards = append(guards, locks...)
	guards = append(guards, reservations...)
	if values[0] != nil {
		grant, err := decode[storedGrant](grantKind, values[0], key, revision)
		if err != nil || grant.Attempt != ref || loaded.state.Cutover.Pending == nil ||
			grant.Effect != *loaded.state.Cutover.Pending || values[0].ModRevision != loaded.stateRevision {
			return PreparedGrant{}, conflict("saved Backing Service grant does not match pending native work")
		}
		return PreparedGrant{
			Effect: grant.Effect, ReplayRevision: values[0].ModRevision,
			Change: workqueue.Change{
				Conditions: append(guards, keyvalue.Condition{Key: key, ModRevision: values[0].ModRevision}),
			},
		}, nil
	}
	cutover, err := loaded.state.Cutover.Begin(loaded.state.Plan)
	if err != nil {
		return PreparedGrant{}, err
	}
	grant := storedGrant{Attempt: ref, Effect: *cutover.Pending}
	raw, err := encode(grantKind, grant)
	if err != nil {
		return PreparedGrant{}, err
	}
	defer clear(raw)
	loaded.state.Cutover, loaded.state.Attempt, loaded.state.LockRevision = cutover, &ref, lockRevision
	prepared, err := loaded.prepareTransition(grant.Effect, key, raw, 2*sequence-1, at, guards)
	if err != nil {
		return PreparedGrant{}, err
	}
	return PreparedGrant{Change: prepared, Effect: grant.Effect}, nil
}

// PrepareReceipt joins verified result evidence to the exact grant and native
// checkpoint. A changed replay cannot overwrite the saved receipt or state.
// New results account for the active attempt's effects even after forward stop.
func (repository *Repository) PrepareReceipt(ctx context.Context, ref AttemptRef, revision int64,
	report Report, at time.Time,
) (PreparedReceipt, error) {
	return repository.prepareReceipt(ctx, ref, revision, report, at, "")
}

func (repository *Repository) prepareReceipt(ctx context.Context, ref AttemptRef, revision int64,
	report Report, at time.Time, verifiedReplicationStep change.Step,
) (PreparedReceipt, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PreparedReceipt{}, err
	}
	var requiredReplicationStep change.Step
	step := report.Receipt.Effect.Step
	if loaded.state.Plan.Operation == change.ChangeRuntime &&
		(step == change.VerifyCandidate || step == change.FenceOriginal || step == change.VerifyFinalData || step == change.EnableCandidate ||
			step == change.SwitchEndpoint || step == change.VerifyServing) {
		requiredReplicationStep = step
	}
	if requiredReplicationStep != verifiedReplicationStep {
		return PreparedReceipt{}, conflict("runtime change checkpoint requires its exact typed replication proof")
	}
	sequence := report.Receipt.Effect.Sequence
	cutover := loaded.state.Cutover
	if report.GrantRevision <= 0 || sequence == 0 || sequence > uint64(len(cutover.Receipts)+1) ||
		sequence > uint64(len(cutover.Receipts)) && cutover.Pending == nil {
		return PreparedReceipt{}, conflict("Backing Service receipt has no corresponding native grant")
	}
	grantKey, receiptKey := GrantKey(ref.WorkID, sequence), ReceiptKey(ref.WorkID, sequence)
	values, err := repository.readExact(ctx, revision, grantKey, receiptKey)
	if err != nil {
		return PreparedReceipt{}, err
	}
	defer keyvalue.ClearValues(values)
	grant, err := decode[storedGrant](grantKind, values[0], grantKey, revision)
	if err != nil || grant.Attempt != ref || grant.Effect != report.Receipt.Effect ||
		values[0].ModRevision != report.GrantRevision {
		return PreparedReceipt{}, conflict("Backing Service receipt differs from the committed grant or revision")
	}
	guards := append(loaded.guards(ref), keyvalue.Condition{Key: grantKey, ModRevision: report.GrantRevision})
	if values[1] != nil {
		retained, err := decode[storedReceipt](receiptKind, values[1], receiptKey, revision)
		if err != nil || retained != (storedReceipt{Attempt: ref, Report: report}) ||
			sequence > uint64(len(cutover.Receipts)) || cutover.Receipts[sequence-1] != report.Receipt ||
			values[1].ModRevision <= report.GrantRevision || values[1].ModRevision > loaded.stateRevision {
			return PreparedReceipt{}, conflict("Backing Service checkpoint already records a different receipt")
		}
		return PreparedReceipt{
			ReplayRevision: values[1].ModRevision,
			Change: workqueue.Change{
				Conditions: append(guards, keyvalue.Condition{Key: receiptKey, ModRevision: values[1].ModRevision}),
			},
		}, nil
	}
	if err := loaded.validateRunning(at); err != nil {
		return PreparedReceipt{}, err
	}
	if loaded.stateRevision != report.GrantRevision {
		return PreparedReceipt{}, conflict("Backing Service receipt has no pending grant at its exact revision")
	}
	locks, _, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return PreparedReceipt{}, err
	}
	next, err := cutover.Acknowledge(loaded.state.Plan, report.Receipt)
	if err != nil {
		return PreparedReceipt{}, err
	}
	raw, err := encode(receiptKind, storedReceipt{Attempt: ref, Report: report})
	if err != nil {
		return PreparedReceipt{}, err
	}
	defer clear(raw)
	loaded.state.Cutover = next
	guards = append(
		guards,
		keyvalue.Condition{Key: workqueue.ExecutorKey(ref.Executor), ModRevision: loaded.view.ExecutorRevision},
	)
	guards = append(guards, locks...)
	prepared, err := loaded.prepareTransition(report.Receipt.Effect, receiptKey, raw, 2*sequence, at, guards)
	if err != nil {
		return PreparedReceipt{}, err
	}
	return PreparedReceipt{Change: prepared}, nil
}

func (loaded snapshot) validateRunning(at time.Time) error {
	attempt := loaded.view.Attempt.Attempt
	if !loaded.view.ActiveAttempt || !loaded.view.CurrentExecutor || loaded.view.ExecutorRevision <= 0 ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running || attempt.StartedAt == nil ||
		attempt.FinishedAt != nil || at.IsZero() || at.Before(*attempt.StartedAt) {
		return conflict("Backing Service change requires its running Agent attempt")
	}
	return nil
}

func (loaded snapshot) guards(ref AttemptRef) []keyvalue.Condition {
	return []keyvalue.Condition{
		{Key: workqueue.TaskKey(ref.TaskID), ModRevision: loaded.view.Work.Task.Revision},
		{Key: workqueue.ItemKey(ref.WorkID), ModRevision: loaded.view.Work.Item.Revision},
		{Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: loaded.view.Attempt.Revision},
		{Key: StateKey(ref.WorkID), ModRevision: loaded.stateRevision},
		{Key: workqueue.CheckpointKey(ref.AttemptID), ModRevision: loaded.view.Checkpoint.Revision},
	}
}

func (loaded snapshot) prepareTransition(effect change.Effect, key string, event []byte, sequence uint64, at time.Time,
	guards []keyvalue.Condition,
) (workqueue.Change, error) {
	if err := loaded.state.Cutover.Validate(loaded.state.Plan); err != nil {
		return workqueue.Change{}, err
	}
	checkpoint := workexecution.Checkpoint{
		AttemptID: loaded.view.Attempt.Attempt.ID, Sequence: sequence, RecordedAt: at.UTC(),
		StageID: stageID(loaded.view.Work.Task.Task, effect.Step), Evidence: evidence(event, loaded.state.Cutover.Plan),
	}
	prepared, err := workqueue.PrepareCheckpoint(
		loaded.view.Work.Item,
		loaded.view.Attempt,
		loaded.view.Checkpoint,
		checkpoint,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	conditions, err := keyvalue.MergeExactGuards(guards, prepared.Conditions)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Mutations)
		return workqueue.Change{}, err
	}
	state, err := encode(stateKind, loaded.state)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Mutations)
		return workqueue.Change{}, err
	}
	if len(conditions)+len(prepared.Mutations)+3 > keyvalue.MaximumOperations {
		keyvalue.ClearMutationValues(prepared.Mutations)
		clear(state)
		return workqueue.Change{}, errs.New(
			errs.KindValidationFailed,
			"Backing Service change exceeds native transaction bounds",
		)
	}
	prepared.Conditions = append(conditions, keyvalue.Condition{Key: key})
	prepared.Mutations = append(prepared.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: StateKey(loaded.state.WorkID), Value: state},
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: append([]byte(nil), event...)},
	)
	return prepared, nil
}
