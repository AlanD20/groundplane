package gitdeliveryoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
)

func (operator *Operator) ConfigureGitGroupMutationAdmission(admission gitdelivery.GroupMutationAdmission) {
	operator.delivery.ConfigureGroupMutationAdmission(admission)
}

func (operator *Operator) ReviewGitGroupDeployment(ctx context.Context, scope workexecution.Scope, groupID string,
	selected []gitdelivery.GroupSourceSelection,
) (gitdelivery.GroupReview, error) {
	return operator.delivery.ReviewGroupRun(ctx, scope, groupID, selected)
}

func (operator *Operator) StartGitGroupDeployment(ctx context.Context, scope workexecution.Scope,
	groupID, runID, reviewID string, selected []gitdelivery.GroupSourceSelection,
) (gitdelivery.GroupExecution, error) {
	return operator.delivery.ScheduleGroupRun(ctx, scope, groupID, runID, reviewID, selected)
}

func (operator *Operator) GitGroupDeployment(ctx context.Context, scope workexecution.Scope, groupID, runID string) (
	gitdelivery.GroupExecution, []gitdelivery.Run, error,
) {
	return operator.delivery.GetGroupRun(ctx, scope, groupID, runID)
}

func (operator *Operator) StopGitGroupDeployment(
	ctx context.Context,
	scope workexecution.Scope,
	groupID, runID string,
) (
	string, error,
) {
	return operator.delivery.StopGroupRun(ctx, scope, groupID, runID)
}
