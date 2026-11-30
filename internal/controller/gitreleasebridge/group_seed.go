package gitreleasebridge

import (
	"context"

	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasegroups"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// GroupSeedAuthorityAt binds marker initialization to existing native scope.
// Subsequent member validation is still required to grant native admission.
func (service *Service) GroupSeedAuthorityAt(ctx context.Context, group gitdelivery.GroupRun, at int64) (
	[]keyvalue.Condition, error,
) {
	if at <= 0 || group.GroupDefinitionKey != releasegroups.ReleaseGroupRecordKey(group.GroupID) {
		return nil, errs.New(
			errs.KindStateConflict,
			"Git Group has no exact native definition for authority initialization",
		)
	}
	scope, err := service.ledger.LoadPlanningScopeAtRevision(ctx, group.Scope.EnvironmentID, at)
	if err != nil {
		return nil, err
	}
	tenant, project, environment := scope.Tenant.Record, scope.Project.Record, scope.Environment.Record
	if scope.ReadRevision != at || tenant.ID != group.Scope.TenantID || project.ID != group.Scope.ProjectID ||
		environment.ID != group.Scope.EnvironmentID || scope.Compose.Revision != group.DesiredRevision ||
		tenant.DeletionTaskID != "" || project.DeletionTaskID != "" || environment.DeletionTaskID != "" {
		return nil, errs.New(errs.KindStateConflict, "Git Group authority scope changed before initialization")
	}
	return []keyvalue.Condition{
		{Key: hierarchy.TenantKey(tenant.ID), ModRevision: scope.Tenant.Revision},
		{Key: hierarchy.ProjectKey(project.ID), ModRevision: scope.Project.Revision},
		{Key: hierarchy.EnvironmentKey(environment.ID), ModRevision: scope.Environment.Revision},
		{Key: deletions.TombstoneKey("tenant", tenant.ID)},
		{Key: deletions.TombstoneKey("project", project.ID)},
		{Key: deletions.TombstoneKey("environment", environment.ID)},
	}, nil
}
