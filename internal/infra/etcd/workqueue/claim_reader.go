package workqueue

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReadRunningClaimGuards joins exact resource ownership to a new effect grant.
// Receipts for an already-authorized effect do not use this gate: they still
// need accounting after replacement, without gaining permission for more work.
func (repository *Repository) ReadRunningClaimGuards(
	ctx context.Context,
	view ResumeView,
) ([]keyvalue.Condition, error) {
	item, attempt := view.Work.Item.Item, view.Attempt.Attempt
	if view.Work.ReadRevision <= 0 || !view.ActiveAttempt || !view.CurrentExecutor ||
		item.Phase != workexecution.Running || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		view.Work.Task.Task.ID != item.TaskID || workexecution.ValidateDelivery(item, attempt) != nil {
		return nil, errs.New(errs.KindStateConflict, "new execution stage requires its current running owner")
	}
	return repository.readResourceClaimGuards(ctx, item, view.Work.ReadRevision)
}

// ReadAssignedClaimGuards proves an unstarted assignment still owns each
// resource it must retain through Start.
func (repository *Repository) ReadAssignedClaimGuards(
	ctx context.Context,
	view ResumeView,
) ([]keyvalue.Condition, error) {
	item, attempt := view.Work.Item.Item, view.Attempt.Attempt
	if view.Work.ReadRevision <= 0 || !view.ActiveAttempt || !view.CurrentExecutor ||
		item.Phase != workexecution.Assigned || attempt.StartedAt != nil || attempt.FinishedAt != nil ||
		view.Work.Task.Task.ID != item.TaskID || workexecution.ValidateDelivery(item, attempt) != nil {
		return nil, errs.New(errs.KindStateConflict, "execution Start requires its current assigned owner")
	}
	return repository.readResourceClaimGuards(ctx, item, view.Work.ReadRevision)
}

func (repository *Repository) readResourceClaimGuards(
	ctx context.Context,
	item workexecution.Item,
	revision int64,
) ([]keyvalue.Condition, error) {
	keys := make([]string, len(item.Claims))
	for index, claim := range item.Claims {
		keys[index] = ClaimKey(claim)
	}
	if len(keys) == 0 {
		return nil, nil
	}
	read, err := repository.read(ctx, keys, revision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	guards := make([]keyvalue.Condition, 0, len(keys))
	for index, value := range read.Values {
		if value == nil {
			return nil, errs.New(errs.KindStateConflict, "execution resource protection is missing")
		}
		owner, err := DecodeClaimOwner(value.Value)
		if err != nil {
			return nil, err
		}
		if owner.TaskID != item.TaskID || owner.WorkItemID != item.ID {
			return nil, errs.New(errs.KindStateConflict, "another operation owns an execution resource")
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index], ModRevision: value.ModRevision})
	}
	return guards, nil
}

// ReadServiceClaim resolves the current effect owner at one fixed revision.
// Ownership is cross-checked against the work item, not inferred from a Task's
// overall status. It grants neither execution nor permission to release a claim.
func (repository *Repository) ReadServiceClaim(
	ctx context.Context,
	resourceID string,
	revision int64,
) (ClaimSnapshot, workexecution.Placement, error) {
	if err := ids.Validate(ids.KindService, resourceID); err != nil {
		return ClaimSnapshot{}, workexecution.Placement{}, err
	}
	claim := workexecution.Claim{ScopeID: resourceID}
	read, err := repository.read(ctx, []string{ClaimKey(claim)}, revision)
	if err != nil {
		return ClaimSnapshot{}, workexecution.Placement{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	result := ClaimSnapshot{Claim: claim}
	value := read.Values[0]
	if value == nil {
		return result, workexecution.Placement{}, nil
	}
	owner, err := DecodeClaimOwner(value.Value)
	if err != nil {
		return ClaimSnapshot{}, workexecution.Placement{}, corrupt()
	}
	view, err := repository.ReadWork(ctx, owner.TaskID, owner.WorkItemID, read.ReadRevision)
	if err != nil {
		return ClaimSnapshot{}, workexecution.Placement{}, err
	}
	if view.Item.Item.Phase == workexecution.Settled || !slices.Contains(view.Item.Item.Claims, claim) {
		return ClaimSnapshot{}, workexecution.Placement{}, corrupt()
	}
	result.Owner, result.Revision = &owner, value.ModRevision
	return result, view.Item.Item.Placement, nil
}
