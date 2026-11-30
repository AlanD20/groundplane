package gitreleasebridge

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareGitRefreshTaskFinish proves a fully settled Git Deploy at the
// planner's exact pre-finish snapshot. The caller must join native Task
// finish and Git Run success to the returned hold release, in one commit.
func (service *Service) PrepareGitRefreshTaskFinish(
	ctx context.Context,
	finished workqueue.FinishedWork,
	preparation etcd.DirectReleasePreparation,
	preparationGuard keyvalue.Condition,
) (gitdelivery.TaskInput, gitdelivery.TaskResult, error) {
	var noInput gitdelivery.TaskInput
	var noResult gitdelivery.TaskResult
	outcome, err := workexecution.CompletionOutcome(finished.Task.Task)
	if err != nil {
		return noInput, noResult, err
	}
	if outcome != workexecution.Succeeded ||
		len(finished.Items) != int(finished.Task.Task.ExpectedItems) {
		return noInput, noResult, gitRefreshEvidenceConflict(
			"Git Deploy does not have a successful settled graph",
		)
	}
	edges, guards, err := service.readGitRefreshAppliedProof(
		ctx, finished.Task, finished.ReadRevision, preparation, preparationGuard,
	)
	if err != nil {
		return noInput, noResult, err
	}
	input, planGuard, err := service.gitRefreshFinishInput(ctx, finished, preparation)
	if err != nil {
		return noInput, noResult, err
	}
	refresh := preparation.GitRefresh
	change, err := edges.PrepareCompleteGitRefreshTask(
		ctx,
		refresh.EdgeHostID,
		refresh.Reservation,
		preparation.Intent.ID,
		finished,
		append(guards, planGuard),
	)
	if err != nil {
		return noInput, noResult, err
	}
	return input, gitdelivery.TaskResult{
		State: gitdelivery.TaskSucceeded, ReleaseID: preparation.Intent.ID, SuccessRevision: finished.ReadRevision,
		SuccessConditions: change.Conditions, SuccessMutations: change.Mutations,
	}, nil
}

func (service *Service) readGitRefreshAppliedProof(
	ctx context.Context, snapshot workqueue.TaskSnapshot, revision int64,
	preparation etcd.DirectReleasePreparation, preparationGuard keyvalue.Condition,
) (*storage.Repository, []keyvalue.Condition, error) {
	task, refresh := snapshot.Task, preparation.GitRefresh
	if refresh == nil || preparation.Remote == nil || !task.PublicationComplete || task.CollectionStartedAt != nil ||
		snapshot.Revision <= 0 ||
		snapshot.Revision > revision ||
		preparationGuard.Key != etcd.DirectReleasePreparationKey(task.ID) ||
		preparationGuard.Prefix ||
		preparationGuard.ModRevision <= 0 ||
		preparationGuard.ModRevision > revision {
		return nil, nil, gitRefreshEvidenceConflict("Git Deploy has no exact refresh preparation")
	}
	edgeStore, ok := service.store.(storage.Store)
	if !ok {
		return nil, nil, gitRefreshEvidenceConflict(
			"Git Deploy has no configured edge evidence reader",
		)
	}
	edges := storage.NewRepository(edgeStore)
	state, err := edges.ReadAt(ctx, refresh.EdgeHostID, revision)
	if err != nil {
		return nil, nil, err
	}
	edge, err := service.queue.ReadWork(
		ctx,
		task.ID,
		workexecution.GitRefreshEdgeWorkID(task),
		revision,
	)
	if err != nil {
		return nil, nil, err
	}
	item := edge.Item.Item
	if edge.ReadRevision != revision || edge.Task.Revision != snapshot.Revision ||
		preparation.MatchGitRefreshWork(task, item) != nil ||
		!successfulGitRefreshWork(item) || item.AttemptNumber == 0 {
		return nil, nil, gitRefreshEvidenceConflict("Git Deploy has no exact successful edge Work")
	}
	attemptView, attempt, err := service.queue.ReadAttempt(
		ctx,
		task.ID,
		item.ID,
		item.AttemptNumber,
		revision,
	)
	if err != nil {
		return nil, nil, err
	}
	if attemptView.ReadRevision != revision || attemptView.Task.Revision != snapshot.Revision ||
		attemptView.Item.Revision != edge.Item.Revision || attempt.Revision <= 0 || attempt.Revision > revision ||
		!matchesAppliedGitRefresh(task, item, attempt.Attempt, preparation, state) {
		return nil, nil, gitRefreshEvidenceConflict(
			"Git Deploy edge Work did not acknowledge its exact applied refresh",
		)
	}
	local, err := hostbindings.ReadLocalIdentity(ctx, service.store, revision)
	if err != nil {
		return nil, nil, err
	}
	if local.Record != refresh.EdgeHostID || local.Revision <= 0 || local.ReadRevision != revision {
		return nil, nil, gitRefreshEvidenceConflict(
			"Git Deploy's edge no longer belongs to the local Host",
		)
	}
	runtime, err := service.gitRefreshServingConditions(ctx, snapshot, revision, preparation, state)
	if err != nil {
		return nil, nil, err
	}
	guards := append(
		runtime,
		preparationGuard,
		keyvalue.Condition{Key: workqueue.TaskKey(task.ID), ModRevision: snapshot.Revision},
		keyvalue.Condition{Key: workqueue.ItemKey(item.ID), ModRevision: edge.Item.Revision},
		keyvalue.Condition{
			Key:         workqueue.AttemptKey(attempt.Attempt.ID),
			ModRevision: attempt.Revision,
		},
		keyvalue.Condition{Key: storage.Key(state.HostID), ModRevision: state.Revision},
		keyvalue.Condition{Key: hostbindings.LocalIdentityKey(), ModRevision: local.Revision},
	)
	return edges, guards, nil
}

func successfulGitRefreshWork(item workexecution.Item) bool {
	return item.Phase == workexecution.Settled && item.Outcome == workexecution.Succeeded &&
		item.Result != nil && item.Input != nil && item.ActiveAttemptID == "" &&
		(item.Cleanup == workexecution.CleanupNone || item.Cleanup == workexecution.CleanupComplete)
}

func gitRefreshEvidenceConflict(message string) error {
	return errs.New(errs.KindStateConflict, message)
}
