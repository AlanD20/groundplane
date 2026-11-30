package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type gitRefreshRestorationEdge struct {
	restored   workqueue.AttemptSnapshot
	noStart    *releaseexecution.GitRestorationNoStart
	conditions []keyvalue.Condition
}

func loadGitRefreshRestorationEdge(
	ctx context.Context, ledger *ReleaseLedger, queue *workqueue.Repository,
	edge workqueue.View, refresh DirectReleaseGitRefresh,
) (gitRefreshRestorationEdge, error) {
	var empty gitRefreshRestorationEdge
	item, task := edge.Item.Item, edge.Task.Task
	current, err := queue.ReadWork(ctx, task.ID, item.ID, edge.ReadRevision)
	if err != nil {
		return empty, err
	}
	if current.ReadRevision != edge.ReadRevision || current.Task.Revision != edge.Task.Revision ||
		current.Item.Revision != edge.Item.Revision {
		return empty, invalidGitReleaseRestoration("Git edge Work changed before restoration proof")
	}
	item = current.Item.Item
	if item.Phase != workexecution.Settled || !unsuccessfulGitEdge(item.Outcome) || item.Result == nil ||
		item.ActiveAttemptID != "" {
		return empty, invalidGitReleaseRestoration("Git restoration requires a settled unsuccessful edge")
	}
	state, err := publicingress.NewRepository(ledger.store).ReadAt(ctx, refresh.EdgeHostID, edge.ReadRevision)
	if err != nil {
		return empty, err
	}
	if state.Revision <= 0 || state.Revision > edge.ReadRevision || state.GitRefresh == nil ||
		!state.GitRefresh.Equal(refresh.Reservation) {
		return empty, invalidGitReleaseRestoration("Git edge restoration differs from the held incumbent receipt")
	}
	staged := state.GitStagedRestoration
	pruned := state.MatchesGitRefreshPrunedRestoration(refresh.Reservation)
	if staged == nil && !refresh.Reservation.MatchesSource(state) ||
		staged != nil && !pruned && !state.MatchesGitRefreshStagedRestoration(refresh.Reservation) {
		return empty, invalidGitReleaseRestoration("Git edge restoration lacks exact source publication authority")
	}
	conditions := []keyvalue.Condition{{Key: publicingress.Key(refresh.EdgeHostID), ModRevision: state.Revision}}
	if item.AttemptNumber == 0 {
		if staged != nil {
			return empty, invalidGitReleaseRestoration("staged Git edge restoration requires its recorded attempt")
		}
		return loadGitRefreshNoAttempt(ctx, ledger, queue, current, state, conditions)
	}
	attempt, err := readGitReleaseRestorationWorkAttempt(ctx, queue, current)
	if err != nil {
		return empty, err
	}
	settledWithEdge := state.Revision == attempt.Revision
	if pruned {
		// The prune supersedes the host row, but retains the original staged
		// observation and the edge result still names its original attempt.
		settledWithEdge = attempt.Revision == current.Item.Revision && attempt.Revision < state.Revision
	}
	if !settledWithEdge || state.LastFailedTaskID != task.ID {
		return empty, invalidGitReleaseRestoration("Git edge result has no exact settled ingress state")
	}
	conditions = append(conditions, keyvalue.Condition{
		Key: workqueue.AttemptKey(attempt.Attempt.ID), ModRevision: attempt.Revision,
	})
	if attempt.Attempt.StartedAt == nil {
		if staged != nil || !matchesGitRefreshUnstartedAttempt(item, attempt.Attempt) {
			return empty, invalidGitReleaseRestoration("Git edge Work did not acknowledge cancellation before Start")
		}
		return gitRefreshRestorationEdge{
			noStart:    gitRefreshNoStart(item, attempt.Attempt.ID),
			conditions: conditions,
		}, nil
	}
	manifest := refresh.Reservation.Manifest
	if staged != nil {
		if !matchesGitRefreshStagedAttempt(item, attempt.Attempt, *staged) {
			return empty, invalidGitReleaseRestoration("Git edge attempt differs from the staged restoration")
		}
		manifest, err = staged.Publication.PrivateEdge.Manifest.Observation()
		if err != nil {
			return empty, err
		}
	}
	if !matchesGitRefreshRestoredAttempt(item, attempt.Attempt, refresh.Reservation.Source, manifest) {
		return empty, invalidGitReleaseRestoration("Git edge Work did not prove restoration to the captured source")
	}
	return gitRefreshRestorationEdge{restored: attempt, conditions: conditions}, nil
}

func matchesGitRefreshStagedAttempt(
	item workexecution.Item, attempt workexecution.Attempt, staged publicingress.GitRefreshStagedRestoration,
) bool {
	return item.ID == staged.WorkID && item.Input != nil && *item.Input == staged.Input &&
		attempt.ID == staged.AttemptID && attempt.Number == staged.AttemptNumber && attempt.Input == staged.Input &&
		attempt.Result != nil && *attempt.Result == staged.Evidence
}

func loadGitRefreshNoAttempt(
	ctx context.Context, ledger *ReleaseLedger, queue *workqueue.Repository,
	view workqueue.View, state publicingress.State, conditions []keyvalue.Condition,
) (gitRefreshRestorationEdge, error) {
	var empty gitRefreshRestorationEdge
	item := view.Item.Item
	if item.Cleanup != workexecution.CleanupNone || item.CleanupResult != nil {
		return empty, invalidGitReleaseRestoration("Git edge Work without assignments still requires cleanup")
	}
	if item.Input != nil {
		// The ingress owner cancels an unauthorized pending publication and
		// settles this Work with its original input reference in one revision.
		if state.LastFailedTaskID != item.TaskID || state.Revision != view.Item.Revision ||
			*item.Result != *item.Input {
			return empty, invalidGitReleaseRestoration("Git edge Work is missing its exact pre-assignment cancellation")
		}
	} else {
		// This includes dependency failure. The native settlement reader
		// verifies the real Work receipt, including its optional dependency.
		settlement, err := queue.ReadInputSettlement(ctx, view)
		if err != nil {
			return empty, err
		}
		if settlement == nil || settlement.Authority != nil {
			return empty, invalidGitReleaseRestoration("Git edge Work has no native no-input settlement")
		}
		condition, err := gitRefreshInputSettlementGuard(ctx, ledger, view)
		if err != nil {
			return empty, err
		}
		conditions = append(conditions, condition)
	}
	return gitRefreshRestorationEdge{noStart: gitRefreshNoStart(item, ""), conditions: conditions}, nil
}

func gitRefreshInputSettlementGuard(
	ctx context.Context,
	ledger *ReleaseLedger,
	view workqueue.View,
) (keyvalue.Condition, error) {
	var empty keyvalue.Condition
	key := workqueue.InputSettlementKey(view.Item.Item.ID)
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: view.ReadRevision})
	if err != nil {
		return empty, err
	}
	if read == nil {
		return empty, invalidGitReleaseRestoration("Git edge no-input settlement is missing")
	}
	defer keyvalue.ClearValues(read.Values)
	if read.ReadRevision != view.ReadRevision || len(read.Values) != 1 || read.Values[0] == nil ||
		read.Values[0].Key != key || read.Values[0].ModRevision != view.Item.Revision {
		return empty, invalidGitReleaseRestoration("Git edge no-input settlement differs from its Work revision")
	}
	return keyvalue.Condition{Key: key, ModRevision: view.Item.Revision}, nil
}

func matchesGitRefreshUnstartedAttempt(item workexecution.Item, attempt workexecution.Attempt) bool {
	if attempt.Direction != workexecution.Forward || attempt.Number != 1 || attempt.StartedAt != nil ||
		attempt.FinishedAt == nil || !attempt.FinishedAt.Equal(item.UpdatedAt) || attempt.Outcome != item.Outcome ||
		attempt.Result == nil || item.Result == nil || item.Cleanup != workexecution.CleanupNone || item.CleanupResult != nil {
		return false
	}
	evidence, err := ingressexecution.ResultReference(
		attempt,
		ingressexecution.Report{Result: ingressexecution.Uncertain},
	)
	return err == nil && evidence == *attempt.Result && evidence == *item.Result
}

func unsuccessfulGitEdge(outcome workexecution.Outcome) bool {
	return outcome == workexecution.Failed || outcome == workexecution.Cancelled || outcome == workexecution.Superseded
}

func gitRefreshNoStart(item workexecution.Item, attemptID string) *releaseexecution.GitRestorationNoStart {
	return &releaseexecution.GitRestorationNoStart{
		TaskID: item.TaskID, WorkItemID: item.ID, AttemptID: attemptID,
		Outcome: item.Outcome, Result: *item.Result, SettledAt: item.UpdatedAt,
	}
}
