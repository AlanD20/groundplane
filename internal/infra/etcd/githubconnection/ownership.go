package githubconnection

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ownerGuard captures the complete live owner ancestry at one store revision.
func (repository *Repository) ownerGuard(ctx context.Context, scope Scope, at int64) ([]keyvalue.Condition, error) {
	_, guards, err := repository.ownerTenantGuard(ctx, scope, at, false)
	return guards, err
}

// Revocation may close credentials while an owner is deleting or gone. When
// a removed ancestor prevents identifying a tenant, an exact absence guard
// proves the connection cannot authorize active work. Deletion itself closed
// the owner authority at the hierarchy transaction.
func (repository *Repository) ownerTenantGuard(ctx context.Context, scope Scope, at int64,
	revoking bool,
) (string, []keyvalue.Condition, error) {
	conditions := make([]keyvalue.Condition, 0, 6)
	tenantID := ""
	for scope.Kind != "" {
		if err := scope.validate(); err != nil {
			return "", nil, err
		}
		if scope.Kind == ids.KindTenant {
			tenantID = scope.ID
		}
		primary, tombstone := ownerKeys(scope)
		result, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{
			Keys: []string{primary, tombstone}, Revision: at,
		})
		if err != nil {
			return "", nil, err
		}
		if result == nil {
			return "", nil, corruption()
		}
		defer keyvalue.ClearValues(result.Values)
		if len(result.Values) != 2 || result.ReadRevision <= 0 || at > 0 && at != result.ReadRevision {
			return "", nil, corruption()
		}
		at = result.ReadRevision
		entry, deletion := result.Values[0], result.Values[1]
		if !ownerVersionAt(entry, primary, at) || !ownerVersionAt(deletion, tombstone, at) {
			return "", nil, corruption()
		}
		conditions = append(conditions,
			keyvalue.Condition{Key: primary, ModRevision: keyvalue.RevisionOf(entry)},
			keyvalue.Condition{Key: tombstone, ModRevision: keyvalue.RevisionOf(deletion)},
		)
		if entry == nil {
			if revoking {
				return tenantID, conditions, nil
			}
			return "", nil, errs.New(errs.KindRequestNotFound, "GitHub connection owner was not found")
		}
		if deletion != nil && !revoking {
			return "", nil, ownerDeleting()
		}
		parent, deleting, err := ownerParent(scope, entry.Value)
		if err != nil {
			return "", nil, err
		}
		if deleting && !revoking {
			return "", nil, ownerDeleting()
		}
		scope = parent
	}
	return tenantID, conditions, nil
}

func ownerVersionAt(entry *keyvalue.KeyValue, key string, at int64) bool {
	return entry == nil || entry.Key == key && entry.ModRevision > 0 && entry.ModRevision <= at
}

func ownerKeys(scope Scope) (string, string) {
	switch scope.Kind {
	case ids.KindTenant:
		return hierarchy.TenantKey(scope.ID), deletions.TombstoneKey(string(deletions.DeletionTargetTenant), scope.ID)
	case ids.KindProject:
		return hierarchy.ProjectKey(scope.ID), deletions.TombstoneKey(string(deletions.DeletionTargetProject), scope.ID)
	default:
		return hierarchy.EnvironmentKey(
				scope.ID,
			), deletions.TombstoneKey(
				string(deletions.DeletionTargetEnvironment),
				scope.ID,
			)
	}
}

func ownerParent(scope Scope, value []byte) (Scope, bool, error) {
	switch scope.Kind {
	case ids.KindTenant:
		tenant, err := hierarchy.DecodeTenant(value)
		if err != nil || tenant.ID != scope.ID {
			return Scope{}, false, corruption()
		}
		return Scope{}, tenant.DeletionTaskID != "", nil
	case ids.KindProject:
		project, err := hierarchy.DecodeProject(value)
		if err != nil || project.ID != scope.ID {
			return Scope{}, false, corruption()
		}
		if project.Kind != hierarchy.ProjectKindTenant {
			return Scope{}, false, errs.New(
				errs.KindValidationFailed,
				"GitHub connections require a tenant-owned project",
			)
		}
		return Scope{Kind: ids.KindTenant, ID: project.TenantID}, project.DeletionTaskID != "", nil
	default:
		environment, err := hierarchy.DecodeEnvironment(value)
		if err != nil || environment.ID != scope.ID {
			return Scope{}, false, corruption()
		}
		return Scope{Kind: ids.KindProject, ID: environment.ProjectID}, environment.DeletionTaskID != "", nil
	}
}

func ownerDeleting() error {
	return errs.New(errs.KindResourceInUse, "GitHub connection owner deletion is in progress")
}
