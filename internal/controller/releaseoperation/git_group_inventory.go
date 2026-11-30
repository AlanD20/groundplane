package releaseoperation

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasegroups"
)

type GitGroupPlanning struct {
	HostID, DefinitionKey                        string
	GroupRevision, DesiredRevision, ReadRevision int64
	Order                                        []string
	Conditions                                   []keyvalue.Condition
}

// ReadGitGroupPlanning is a read-only port over native release ownership. Scope
// is provided by the authenticated caller, and no repository names are trusted.
func (service *Service) ReadGitGroupPlanning(ctx context.Context, owner workexecution.Scope, groupID string) (
	GitGroupPlanning, error,
) {
	var empty GitGroupPlanning
	if owner.Validate() != nil || owner.TenantID == "" || owner.ProjectID == "" || owner.EnvironmentID == "" {
		return empty, invalidGitGroupDeploy()
	}
	scope, err := service.ledger.LoadPlanningScope(ctx, owner.EnvironmentID)
	if err != nil {
		return empty, err
	}
	if scope.Tenant.Record.ID != owner.TenantID || scope.Project.Record.ID != owner.ProjectID ||
		scope.Environment.Record.ID != owner.EnvironmentID {
		return empty, staleGitGroupDeploy()
	}
	at := scope.ReadRevision
	group, err := service.groups.GetAtRevision(ctx, groupID, at)
	if err != nil {
		return empty, err
	}
	if group.Group.EnvironmentID != owner.EnvironmentID || group.Group.ID != groupID || group.ReadRevision != at {
		return empty, staleGitGroupDeploy()
	}
	if _, err := service.ledger.LoadPlanningServices(ctx, scope, group.Group.Order); err != nil {
		return empty, err
	}
	host, err := service.ledger.ReadGroupReleaseHost(ctx, at)
	if err != nil {
		return empty, err
	}
	groupKey := releasegroups.ReleaseGroupRecordKey(groupID)
	conditions := append(
		slices.Clone(host.Conditions),
		keyvalue.Condition{Key: groupKey, ModRevision: group.Revision},
		keyvalue.Condition{
			Key:         blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID),
			ModRevision: scope.Compose.Revision,
		},
		keyvalue.Condition{Key: hierarchy.EnvironmentKey(owner.EnvironmentID), ModRevision: scope.Environment.Revision},
		keyvalue.Condition{
			Key:         hierarchy.EnvironmentMutationEpochKey(owner.EnvironmentID),
			ModRevision: scope.EnvironmentEpochRevision,
		},
		keyvalue.Condition{Key: hierarchy.ProjectKey(owner.ProjectID), ModRevision: scope.Project.Revision},
		keyvalue.Condition{Key: hierarchy.TenantKey(owner.TenantID), ModRevision: scope.Tenant.Revision},
		keyvalue.Condition{Key: deletions.TombstoneKey("environment", owner.EnvironmentID)},
		keyvalue.Condition{Key: deletions.TombstoneKey("project", owner.ProjectID)},
		keyvalue.Condition{Key: deletions.TombstoneKey("tenant", owner.TenantID)},
		keyvalue.Condition{Key: deletions.TombstoneKey(string(deletions.DeletionTargetReleaseGroup), groupID)},
	)
	return GitGroupPlanning{HostID: host.Binding.HostID, DefinitionKey: groupKey, GroupRevision: group.Revision,
		DesiredRevision: scope.Compose.Revision, ReadRevision: at, Order: slices.Clone(group.Group.Order), Conditions: conditions}, nil
}
