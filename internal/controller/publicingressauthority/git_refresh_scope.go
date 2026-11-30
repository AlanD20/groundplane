package publicingressauthority

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentqueries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (source *OriginAuthority) gitRefreshScope(
	ctx context.Context,
	scope workexecution.Scope,
	revision int64,
) (keyvalue.Versioned[environmentqueries.DeclaredResources], []keyvalue.Condition, error) {
	var empty keyvalue.Versioned[environmentqueries.DeclaredResources]
	guards, err := source.scopeConditions(ctx, scope, revision)
	if err != nil {
		return empty, nil, err
	}
	declared, found, err := environmentqueries.ReadDeclaredResources(
		ctx,
		source.authority.store,
		scope.EnvironmentID,
		revision,
	)
	if err != nil {
		return empty, nil, err
	}
	if !found || declared.ReadRevision != revision || declared.Revision <= 0 ||
		declared.Record.EnvironmentID != scope.EnvironmentID {
		return empty, nil, conflict(
			"Git edge refresh requires an exact current Environment declaration",
		)
	}
	environment, err := source.authority.environmentConditions(ctx, declared, revision)
	if err != nil {
		return empty, nil, err
	}
	keys := []string{
		hierarchy.TenantKey(scope.TenantID),
		hierarchy.EnvironmentMutationEpochKey(scope.EnvironmentID),
		deletions.TombstoneKey("tenant", scope.TenantID),
		deletions.TombstoneKey("project", scope.ProjectID),
		deletions.TombstoneKey("environment", scope.EnvironmentID),
	}
	read, err := source.authority.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: keys, Revision: revision},
	)
	if err != nil {
		return empty, nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(keys) {
		return empty, nil, incomplete("Git edge refresh scope snapshot is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	for index, value := range read.Values {
		if index < 2 && (value == nil || value.Key != keys[index] || value.ModRevision <= 0 ||
			value.ModRevision > revision) || index >= 2 && value != nil {
			return empty, nil, conflict("Git edge refresh scope changed or is being removed")
		}
		guards = append(
			guards,
			keyvalue.Condition{Key: keys[index], ModRevision: keyvalue.RevisionOf(value)},
		)
	}
	tenant, tenantErr := hierarchy.DecodeTenant(read.Values[0].Value)
	epoch, epochErr := backupruntime.DecodeEnvironmentMutationEpochRecord(read.Values[1].Value)
	if tenantErr != nil || epochErr != nil || tenant.ID != scope.TenantID ||
		tenant.DeletionTaskID != "" ||
		epoch.EnvironmentID != scope.EnvironmentID {
		return empty, nil, conflict("Git edge refresh scope authority is invalid")
	}
	return declared, append(guards, environment...), nil
}

func uniqueGitRefreshConditions(guards []keyvalue.Condition) []keyvalue.Condition {
	unique := guards[:0]
	for _, condition := range guards {
		if !slices.Contains(unique, condition) {
			unique = append(unique, condition)
		}
	}
	return unique
}
