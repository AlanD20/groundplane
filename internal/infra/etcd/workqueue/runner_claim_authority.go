package workqueue

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
)

// addRunnerClaimTenantEpoch applies only to the controller-side claim used in
// Runner Recheck. The captured Task revision binds the owner scope.
func addRunnerClaimTenantEpoch(change *Change, item workexecution.Item, task workexecution.Task) error {
	for _, claim := range item.Claims {
		if claim.HostID != "" || ids.Validate(ids.KindRunner, claim.ScopeID) != nil {
			continue
		}
		if task.ID != item.TaskID || claim.ScopeID != item.TargetID ||
			item.Placement.Executor != workexecution.Controller {
			return invalid("Runner execution claim differs from its captured Task")
		}
		switch item.Operation {
		case workexecution.Runner,
			workexecution.RunnerCheck,
			workexecution.RunnerSoftware,
			workexecution.RunnerScopedMigration:
		default:
			return invalid("Runner execution claim has an unrelated operation")
		}
		mutations, err := gitgroupauthority.AppendMutations(
			change.Mutations,
			gitgroupauthority.Tenant(task.Scope.TenantID),
		)
		if err != nil {
			return err
		}
		change.Mutations = mutations
		return nil
	}
	return nil
}
