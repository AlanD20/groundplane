package gitgroupoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (operator *Operator) runScope(
	ctx context.Context, envID, groupID, runID string,
) (workexecution.Scope, error) {
	if ids.Validate(ids.KindOperation, runID) != nil {
		return workexecution.Scope{}, errs.New(errs.KindValidationFailed, "Git Group run ID is invalid")
	}
	return operator.scope(ctx, envID, groupID)
}

func (operator *Operator) scope(ctx context.Context, envID, groupID string) (workexecution.Scope, error) {
	var empty workexecution.Scope
	if ids.Validate(ids.KindEnvironment, envID) != nil || ids.Validate(ids.KindReleaseGroup, groupID) != nil {
		return empty, errs.New(errs.KindValidationFailed, "Git Group requires an Environment and Release Group ID")
	}
	environment, revision, err := operator.scopeRecord(ctx, hierarchy.EnvironmentKey(envID), 0)
	if err != nil {
		return empty, err
	}
	if environment == nil {
		return empty, errs.New(errs.KindEnvironmentNotFound, "Environment was not found")
	}
	defer clear(environment.Value)
	env, err := hierarchy.DecodeEnvironment(environment.Value)
	if err != nil || env.ID != envID {
		return empty, inconsistent()
	}
	projectRow, _, err := operator.scopeRecord(ctx, hierarchy.ProjectKey(env.ProjectID), revision)
	if err != nil {
		return empty, err
	}
	if projectRow == nil {
		return empty, inconsistent()
	}
	defer clear(projectRow.Value)
	project, err := hierarchy.DecodeProject(projectRow.Value)
	if err != nil || project.ID != env.ProjectID {
		return empty, inconsistent()
	}
	if project.Kind != hierarchy.ProjectKindTenant {
		return empty, errs.New(errs.KindScopeUnauthorized, "Git Group delivery requires a Tenant Environment")
	}
	tenantRow, _, err := operator.scopeRecord(ctx, hierarchy.TenantKey(project.TenantID), revision)
	if err != nil {
		return empty, err
	}
	if tenantRow == nil {
		return empty, inconsistent()
	}
	defer clear(tenantRow.Value)
	tenant, err := hierarchy.DecodeTenant(tenantRow.Value)
	if err != nil || tenant.ID != project.TenantID {
		return empty, inconsistent()
	}
	return workexecution.Scope{TenantID: tenant.ID, ProjectID: project.ID, EnvironmentID: env.ID}, nil
}

func (operator *Operator) scopeRecord(
	ctx context.Context, key string, at int64,
) (*keyvalue.KeyValue, int64, error) {
	read, err := operator.reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: at})
	if err != nil {
		return nil, 0, err
	}
	if read == nil || len(read.Values) != 1 || read.ReadRevision <= 0 || (at > 0 && read.ReadRevision != at) {
		return nil, 0, inconsistent()
	}
	entry := read.Values[0]
	if entry != nil && (entry.Key != key || entry.ModRevision <= 0 || entry.ModRevision > read.ReadRevision) {
		clear(entry.Value)
		return nil, 0, inconsistent()
	}
	return entry, read.ReadRevision, nil
}
