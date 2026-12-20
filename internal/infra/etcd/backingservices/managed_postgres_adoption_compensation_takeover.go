package backingservices

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedAdoptionCompensationTakeoverKind = "managed-postgres-adoption-compensation-takeover"

type managedAdoptionCompensationCursor struct {
	Revision int64               `json:"revision"`
	Evidence workexecution.Input `json:"evidence"`
}

type managedAdoptionCompensationTakeover struct {
	PriorAttemptID   string                              `json:"prior_attempt_id"`
	BoundaryRevision int64                               `json:"boundary_revision"`
	BoundaryEvidence workexecution.Input                 `json:"boundary_evidence"`
	Cursor           []managedAdoptionCompensationCursor `json:"cursor"`
	RecordedAt       time.Time                           `json:"recorded_at"`
}

func managedAdoptionCompensationTakeoverKey(workID, priorAttemptID string) string {
	return managedAdoptionRecoveryKey(workID) + "/takeover/" + priorAttemptID
}

// PrepareManagedPostgresAdoptionCompensationTakeover retires the replaced
// Recovery assignment and queues its continuation. The caller must commit
// before dispatching that continuation. No external effect is marked settled.
func (repository *Repository) PrepareManagedPostgresAdoptionCompensationTakeover(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.ResumeView,
	auth agentregistration.WorkAuthorization,
	volumeRoot string,
	at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if repository == nil || queue == nil || keyvalue.ValidateContext(ctx) != nil || !recordcodec.IsCanonicalUTC(at) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	task, item, prior := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	actor := auth.Identity()
	if view.CurrentExecutor || !view.ActiveAttempt || !task.PublicationComplete || task.FinishedAt != nil ||
		task.CollectionStartedAt != nil || task.Action != workexecution.ActionUpdate || item.ID != ManagedPostgresAdoptionWorkID(task) ||
		prior.Direction != workexecution.Recovery || prior.Number < 2 || prior.FinishedAt != nil || actor.Executor != workexecution.Agent ||
		actor.HostID != prior.Executor.HostID || actor.Generation <= prior.Executor.Generation ||
		workexecution.ValidateDelivery(item, prior) != nil {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	session, err := auth.Conditions()
	if err != nil {
		return zero, err
	}
	if !slices.Contains(
		session,
		keyvalue.Condition{Key: workqueue.ExecutorKey(actor), ModRevision: view.ExecutorRevision},
	) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	completion, err := queue.ReadInterruptedAt(ctx, view, workexecution.BackingChange)
	if err != nil {
		return zero, err
	}
	claims := make([]keyvalue.Condition, 0, len(completion.Claims))
	for _, owner := range completion.Claims {
		claims = append(claims, keyvalue.Condition{Key: workqueue.ClaimKey(owner.Claim), ModRevision: owner.Revision})
	}
	basis, err := repository.readManagedPostgresAdoptionCompensationBasis(ctx, queue, view, claims, volumeRoot)
	if err != nil {
		return zero, err
	}
	defer clear(basis.Reservation.plan.PriorBytes)
	chain, err := repository.loadManagedAdoptionCompensationChain(ctx, basis)
	if err != nil {
		return zero, err
	}
	if at.Before(chain.LastAt) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	if chain.Sequence%2 != 0 && at.Before(chain.Stages[chain.Sequence/2].Grant.ExpiresAt) {
		return zero, nil
	}
	return prepareManagedAdoptionCompensationTakeover(basis, chain, completion, session, at)
}

func prepareManagedAdoptionCompensationTakeover(
	basis managedAdoptionCompensationBasis,
	chain managedAdoptionCompensationChain,
	completion workqueue.Completion,
	session []keyvalue.Condition,
	at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	prior := basis.View.Attempt.Attempt
	saved := managedAdoptionCompensationTakeover{PriorAttemptID: prior.ID, BoundaryRevision: basis.BoundaryRevision,
		BoundaryEvidence: basis.BoundaryRef, Cursor: chain.Cursor, RecordedAt: at}
	raw, err := recordcodec.Encode(managedAdoptionCompensationTakeoverKind, saved)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:  workexecution.Failed,
		Evidence: managedAdoptionFenceEvidence(prior.Input, raw),
	}
	queued, err := workqueue.PrepareInterruptedBackingChangeRecoveryContinuation(completion, at.Add(15*time.Minute))
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(queued.Mutations)
	key := managedAdoptionCompensationTakeoverKey(prior.WorkItemID, prior.ID)
	guards := append(slices.Clone(chain.Guards), keyvalue.Condition{Key: key})
	joined, err := workqueue.JoinChanges(
		queued,
		workqueue.Change{Conditions: session},
		workqueue.Change{
			Conditions: guards,
			Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
		},
	)
	if err != nil {
		return zero, err
	}
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(joined.Conditions, joined.Mutations); err != nil {
		return zero, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, nil
}

// readManagedAdoptionCompensationTakeover reopens the contiguous retained
// prefix sealed with the immediately preceding attempt's termination.
func (repository *Repository) readManagedAdoptionCompensationTakeover(ctx context.Context, queue *workqueue.Repository,
	basis *managedAdoptionCompensationBasis,
) error {
	view, current := basis.View, basis.View.Attempt.Attempt
	if current.Number == 2 {
		return nil
	}
	_, indexed, err := queue.ReadAttempt(
		ctx,
		current.TaskID,
		current.WorkItemID,
		current.Number-1,
		view.Work.ReadRevision,
	)
	if err != nil {
		return err
	}
	prior := indexed.Attempt
	item := view.Work.Item.Item
	if prior.FinishedAt == nil || prior.Result == nil || prior.Outcome != workexecution.Failed ||
		prior.Direction != workexecution.Recovery ||
		prior.Input != current.Input ||
		prior.Executor.HostID != current.Executor.HostID ||
		prior.Executor.Generation >= current.Executor.Generation ||
		item.CleanupResult == nil ||
		*item.CleanupResult != *prior.Result ||
		prior.FinishedAt.After(current.AssignedAt) ||
		indexed.Revision >= view.Attempt.Revision {
		return invalidManagedPostgresAdoptionWork()
	}
	key := managedAdoptionCompensationTakeoverKey(current.WorkItemID, prior.ID)
	rows, err := readManagedAdoptionFenceRows(ctx, repository, view.Work.ReadRevision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 || row.ModRevision != indexed.Revision ||
		managedAdoptionFenceEvidence(current.Input, row.Value) != *prior.Result {
		return invalidManagedPostgresAdoptionWork()
	}
	saved, err := recordcodec.Decode[managedAdoptionCompensationTakeover](
		row.Value,
		managedAdoptionCompensationTakeoverKind,
	)
	if err != nil || saved.PriorAttemptID != prior.ID || saved.BoundaryRevision != basis.BoundaryRevision ||
		saved.BoundaryEvidence != basis.BoundaryRef || !saved.RecordedAt.Equal(*prior.FinishedAt) ||
		len(saved.Cursor) > 2*len(managedAdoptionCompensationActions) {
		return invalidManagedPostgresAdoptionWork()
	}
	previous := saved.BoundaryRevision
	for _, cursor := range saved.Cursor {
		if cursor.Revision <= previous || cursor.Revision >= row.ModRevision || cursor.Evidence.Validate() != nil ||
			cursor.Evidence.ID != current.Input.ID {
			return invalidManagedPostgresAdoptionWork()
		}
		previous = cursor.Revision
	}
	basis.Retained = saved.Cursor
	basis.TakeoverRevision = row.ModRevision
	basis.Guards, err = joinManagedAdoptionFenceGuards(basis.Guards, []keyvalue.Condition{
		{Key: key, ModRevision: row.ModRevision}, {Key: workqueue.AttemptKey(prior.ID), ModRevision: indexed.Revision},
	})
	return err
}
