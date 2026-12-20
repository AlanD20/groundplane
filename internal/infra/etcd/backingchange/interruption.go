package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const interruptedBeforeGrantKind = "backing-change-interrupted-before-grant"

func interruptedBeforeGrantKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted/" + ref.AttemptID
}

type interruptedBeforeGrant struct {
	Attempt     AttemptRef             `json:"attempt"`
	Replacement workexecution.Identity `json:"replacement"`
	ExecutorRev int64                  `json:"executor_revision"`
	Plan        workexecution.Input    `json:"plan"`
	Outcome     workexecution.Outcome  `json:"outcome"`
	RecordedAt  time.Time              `json:"recorded_at"`
}

// PrepareInterruptedBeforeGrant joins proof of zero effect authority to the
// original attempt's failure and resource release. The caller must commit it
// under the replacement Agent's authenticated session guards.
func (repository *Repository) PrepareInterruptedBeforeGrant(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (workqueue.Change, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	view := loaded.view
	if replacement.Validate() != nil || replacement.Executor != workexecution.Agent ||
		replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation ||
		loaded.state.Cutover.Pending != nil ||
		len(loaded.state.Cutover.Receipts) != 0 {
		return workqueue.Change{}, conflict(
			"interrupted Backing Service work requires its replacement Agent and an empty effect ledger",
		)
	}
	executorKey, grantKey := workqueue.ExecutorKey(replacement), GrantKey(ref.WorkID, 1)
	values, err := repository.readExact(ctx, revision, executorKey, grantKey)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] == nil || values[0].ModRevision != view.ExecutorRevision || values[1] != nil {
		return workqueue.Change{}, conflict("replacement Agent or first Backing Service grant changed")
	}
	executor, err := workqueue.DecodeExecutor(values[0].Value)
	if err != nil || executor.Identity != replacement {
		return workqueue.Change{}, conflict("interrupted Backing Service work belongs to another host executor")
	}
	completion, err := repository.work.ReadBackingChangeBeforeEffectsAt(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	locks, err := repository.prepareLockRelease(ctx, loaded, loaded.guards(ref), ref)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	outcome := workexecution.Failed
	if view.Work.Task.Task.Stop != nil {
		outcome = view.Work.Task.Task.Stop.Outcome
	} else if view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	proof, err := encode(interruptedBeforeGrantKind, interruptedBeforeGrant{
		Attempt: ref, Replacement: replacement, ExecutorRev: view.ExecutorRevision,
		Plan: loaded.state.Cutover.Plan, Outcome: outcome, RecordedAt: at.UTC(),
	})
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(proof)
	completion.At = at.UTC()
	completion.Result = workexecution.Completion{
		Outcome:        outcome,
		Evidence:       evidence(proof, loaded.state.Cutover.Plan),
		EffectsSettled: true,
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	var release workqueue.Change
	if loaded.state.Plan.Operation == change.ChangeRuntime {
		release, err = repository.preparePostgresReplicationBeforeBridgeRelease(ctx, loaded)
		if err != nil {
			return workqueue.Change{}, err
		}
		defer keyvalue.ClearMutationValues(release.Mutations)
	}
	proofKey := interruptedBeforeGrantKey(ref)
	joined, err := workqueue.JoinChanges(settled, locks, release, workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: grantKey}, {Key: proofKey}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: proofKey, Value: proof}},
	})
	if err != nil {
		return workqueue.Change{}, err
	}
	if len(release.Mutations) != 0 {
		if err := backupruntime.ValidateBackupRuntimeTransactionBounds(joined.Conditions, joined.Mutations); err != nil {
			return workqueue.Change{}, err
		}
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, nil
}
