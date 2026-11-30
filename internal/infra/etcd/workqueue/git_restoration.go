package workqueue

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// PrepareGitReleaseRestorationInput seals a required compensation from the
// earlier completed Release and failed edge at one revision. The operation
// owner supplies proof that the original edge is serving and owns its hold.
func (repository *Repository) PrepareGitReleaseRestorationInput(
	ctx context.Context,
	view View,
	input workexecution.Input,
	proof []keyvalue.Condition,
	at time.Time,
) (Change, error) {
	if !validWaitingGitRestoration(view, at) {
		return Change{}, invalid("Git release restoration requires its exact waiting Work")
	}
	guards, err := repository.readGitRestorationCause(ctx, view, proof)
	if err != nil {
		return Change{}, err
	}
	return prepareGitCompensationInput(view, input, append(guards, proof...), at)
}

func prepareGitCompensationInput(
	view View,
	input workexecution.Input,
	proof []keyvalue.Condition,
	at time.Time,
) (Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !at.Before(task.Deadline) || !at.Before(item.Deadline) {
		if task.Progress.Assigned != 0 || task.Progress.Running != 0 {
			return Change{}, nil
		}
		view.Item.Item.Deadline = at.Add(moveCompensationWindow)
		if view.Item.Item.Deadline.After(task.Deadline) {
			view.Task.Task.Deadline = view.Item.Item.Deadline
		}
	}
	change, err := PrepareInput(view.Task, view.Item, input, at)
	if err != nil {
		return Change{}, err
	}
	change.Conditions = append(change.Conditions, proof...)
	return change, nil
}

// PrepareGitReleaseRestorationWaiver settles only an unstarted restoration
// the operation owner proves unnecessary. The Git reservation remains held
// until aggregate finish joins the exact Work and edge evidence.
func (repository *Repository) PrepareGitReleaseRestorationWaiver(ctx context.Context, view View,
	outcome workexecution.Outcome, reason string, proof []keyvalue.Condition, at time.Time,
) (Change, error) {
	if !validWaitingGitRestoration(view, at) {
		return Change{}, invalid("Git restoration waiver requires its exact waiting Work")
	}
	members, err := repository.readGitRestorationMembers(ctx, view)
	if err != nil {
		return Change{}, err
	}
	edge, release := members.edge.Item, members.release.Item
	if edge.Phase != workexecution.Settled || release.Phase != workexecution.Settled ||
		(edge.Outcome == workexecution.Succeeded) != (release.Outcome == workexecution.Succeeded) {
		return Change{}, invalid(
			"Git restoration waiver requires a settled edge and no remaining Release compensation",
		)
	}
	for _, condition := range members.guards() {
		if !slices.Contains(proof, condition) {
			return Change{}, invalid(
				"Git restoration waiver requires exact native edge and Release evidence",
			)
		}
	}
	return repository.prepareGitCompensationWaiver(ctx, view, outcome, reason, proof, at)
}

func (repository *Repository) prepareGitCompensationWaiver(ctx context.Context, view View,
	outcome workexecution.Outcome, reason string, proof []keyvalue.Condition, at time.Time,
) (Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if outcome != workexecution.Succeeded && outcome != workexecution.Cancelled &&
		outcome != workexecution.Superseded ||
		reason == "" ||
		len(reason) > 512 ||
		strings.TrimSpace(reason) != reason {
		return Change{}, invalid("Git compensation waiver requires an explicit outcome and reason")
	}
	reservation, err := repository.RequireEnvironmentReservation(ctx, task, view.ReadRevision)
	if err != nil {
		return Change{}, err
	}
	if task.Stop != nil {
		outcome = task.Stop.Outcome
	}
	change, err := recordInputSettlement(view, InputSettlement{
		TaskID: task.ID, WorkID: item.ID, Outcome: outcome, Reason: reason, At: at, Authority: &task.Intent,
	})
	if err != nil {
		return Change{}, err
	}
	change.Conditions = append(change.Conditions, reservation,
		keyvalue.Condition{Key: AttemptIndexPrefix(item.ID), Prefix: true})
	change.Conditions = append(change.Conditions, proof...)
	return change, nil
}

func validWaitingGitRestoration(view View, at time.Time) bool {
	return workexecution.IsGitReleaseRestoration(view.Task.Task, view.Item.Item) &&
		validWaitingGitCompensation(view, at)
}

func validWaitingGitCompensation(view View, at time.Time) bool {
	item := view.Item.Item
	return validGitCompensationView(view, at) && !item.ForwardRevoked && waitingInput(item) &&
		item.AttemptNumber == 0 && item.ActiveAttemptID == "" && item.Cleanup == workexecution.CleanupNone &&
		item.Result == nil && item.FirstFailure == nil
}

func validGitCompensationView(view View, at time.Time) bool {
	task, item := view.Task.Task, view.Item.Item
	return task.Validate() == nil && item.Validate() == nil &&
		task.PublicationComplete && task.FinishedAt == nil && task.CollectionStartedAt == nil &&
		view.Task.Revision > 0 && view.Item.Revision > 0 &&
		view.ReadRevision >= max(view.Task.Revision, view.Item.Revision) &&
		!at.IsZero() &&
		at.Location() == time.UTC &&
		!at.Before(task.UpdatedAt) &&
		!at.Before(item.UpdatedAt)
}

// PrepareGitReleaseRestorationWindow renews only sealed idle compensation.
// No executor gets a slot or Start grant until the operation owner rechecks
// the sealed input and active edge restoration.
func (repository *Repository) PrepareGitReleaseRestorationWindow(
	ctx context.Context, view View, at time.Time,
) (Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !workexecution.IsGitReleaseRestoration(task, item) || !expiredIdleGitCompensation(view, at) {
		return Change{}, invalid("deadline renewal requires expired Git restoration Work")
	}
	if task.Progress.Assigned != 0 || task.Progress.Running != 0 {
		return Change{}, nil
	}
	guards, err := repository.readGitRestorationCause(ctx, view, nil)
	if err != nil {
		return Change{}, err
	}
	return repository.prepareMoveWindow(ctx, view, at, guards...)
}

func expiredIdleGitCompensation(view View, at time.Time) bool {
	task, item := view.Task.Task, view.Item.Item
	return validGitCompensationView(view, at) && item.Input != nil && item.ActiveAttemptID == "" &&
		!item.ForwardRevoked && item.Cleanup == workexecution.CleanupNone &&
		(item.Phase == workexecution.Ready || retryWaiting(item)) &&
		(!at.Before(task.Deadline) || !at.Before(item.Deadline))
}

func (repository *Repository) readGitRestorationCause(
	ctx context.Context,
	view View,
	proof []keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	members, err := repository.readGitRestorationMembers(ctx, view)
	if err != nil {
		return nil, err
	}
	edge, release := members.edge.Item, members.release.Item
	if edge.Phase != workexecution.Settled || !unsuccessfulGitRestorationEdge(edge.Outcome) ||
		edge.Result == nil ||
		edge.Cleanup != workexecution.CleanupNone && edge.Cleanup != workexecution.CleanupComplete {
		return nil, invalid("Git restoration requires its settled unsuccessful native edge Work")
	}
	if release.Phase != workexecution.Settled || release.ActiveAttemptID != "" ||
		release.Input == nil || release.Result == nil || release.AttemptNumber == 0 {
		return nil, invalid(
			"Git restoration requires a settled native Release on the captured Host",
		)
	}
	guards := members.guards()
	if release.Outcome != workexecution.Succeeded {
		late, err := repository.readStoppedGitRestorationCause(ctx, view, members)
		if err != nil {
			return nil, err
		}
		guards = append(guards, late...)
	}
	if view.Item.Item.Input == nil {
		for _, condition := range guards {
			if !slices.Contains(proof, condition) {
				return nil, invalid("Git restoration proof differs from its native Release and edge Work")
			}
		}
	}
	reservation, err := repository.RequireEnvironmentReservation(ctx, view.Task.Task, view.ReadRevision)
	if err != nil {
		return nil, err
	}
	guards = append(guards, reservation)
	if edge.AttemptNumber != 0 {
		if edge.Input == nil {
			return nil, invalid("previously assigned Git edge lost its captured input")
		}
		return guards, nil
	}
	if edge.Cleanup != workexecution.CleanupNone || edge.CleanupResult != nil {
		return nil, invalid("never-assigned Git edge still has cleanup ownership")
	}
	guards = append(guards, keyvalue.Condition{Key: AttemptIndexPrefix(edge.ID), Prefix: true})
	if edge.Input == nil {
		settlement, err := repository.ReadInputSettlement(ctx, View{
			Task: view.Task, Item: members.edge, ReadRevision: view.ReadRevision,
		})
		if err != nil {
			return nil, err
		}
		if settlement == nil || settlement.Authority != nil {
			return nil, invalid("never-assigned Git edge has no authenticated no-input settlement")
		}
		guards = append(guards, keyvalue.Condition{
			Key: InputSettlementKey(edge.ID), ModRevision: members.edge.Revision,
		})
	} else if *edge.Result != *edge.Input {
		return nil, invalid("never-assigned Git edge has no exact input cancellation")
	}
	return guards, nil
}

func unsuccessfulGitRestorationEdge(outcome workexecution.Outcome) bool {
	return outcome == workexecution.Failed || outcome == workexecution.Cancelled ||
		outcome == workexecution.Superseded
}

type gitRestorationMembers struct {
	edge, release ItemSnapshot
}

func (members gitRestorationMembers) guards() []keyvalue.Condition {
	return []keyvalue.Condition{
		{Key: ItemKey(members.edge.Item.ID), ModRevision: members.edge.Revision},
		{Key: ItemKey(members.release.Item.ID), ModRevision: members.release.Revision},
	}
}

func (repository *Repository) readGitRestorationMembers(
	ctx context.Context,
	view View,
) (gitRestorationMembers, error) {
	task, item := view.Task.Task, view.Item.Item
	edge, err := repository.ReadWork(
		ctx,
		task.ID,
		workexecution.GitRefreshEdgeWorkID(task),
		view.ReadRevision,
	)
	if err != nil {
		return gitRestorationMembers{}, err
	}
	cutover := edge.Item.Item
	if edge.Task.Revision != view.Task.Revision ||
		cutover.Operation != workexecution.PublicIngress ||
		cutover.Placement.Executor != workexecution.Agent ||
		cutover.TargetID != cutover.Placement.HostID ||
		cutover.Placement.HostID == item.Placement.HostID ||
		len(cutover.Dependencies) < 2 ||
		len(cutover.Claims) != 1 ||
		cutover.Claims[0] != (workexecution.Claim{HostID: cutover.TargetID, ScopeID: cutover.TargetID}) ||
		!cutover.CreatedAt.Equal(task.CreatedAt) {
		return gitRestorationMembers{}, invalid(
			"Git restoration requires its captured native edge Work",
		)
	}
	release, err := repository.ReadWork(ctx, task.ID, cutover.Dependencies[0], view.ReadRevision)
	if err != nil {
		return gitRestorationMembers{}, err
	}
	prior := release.Item.Item
	if release.Task.Revision != view.Task.Revision || prior.Operation != workexecution.Release ||
		prior.TargetID != item.TargetID || prior.Placement != item.Placement || !prior.CreatedAt.Equal(task.CreatedAt) {
		return gitRestorationMembers{}, invalid(
			"Git restoration requires its captured native Release on the original Host",
		)
	}
	return gitRestorationMembers{edge: edge.Item, release: release.Item}, nil
}
