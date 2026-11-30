package gitpreviewpolicy

import (
	"context"

	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// RetirementConditions proves positive revocation independently of eligibility
// for new work. The caller must also compare the exact retained preview state.
func (repository *Repository) RetirementConditions(
	ctx context.Context,
	snapshot Snapshot,
	tenantID string,
	expected policy.Source,
) ([]keyvalue.Condition, error) {
	if snapshot.ReadRevision <= 0 || expected.Validate() != nil {
		return nil, changed()
	}
	current, err := repository.Lookup(ctx, snapshot.Policy.ProjectID, snapshot.ReadRevision)
	if err != nil {
		return nil, err
	}
	if current != snapshot {
		return nil, changed()
	}
	if !snapshot.Found() || snapshot.Policy.Source != expected || snapshot.Policy.TenantID != tenantID {
		return []keyvalue.Condition{snapshot.Condition()}, nil
	}
	guards, err := repository.connections.RetirementFence(
		ctx,
		githubconnection.Scope{Kind: expected.ScopeKind, ID: expected.ScopeID},
		expected.ConnectionID,
		expected.Generation,
		snapshot.ReadRevision,
	)
	if err != nil {
		return nil, err
	}
	if len(guards) > 0 {
		return append(guards, snapshot.Condition()), nil
	}
	keys := []string{hierarchy.ProjectKey(snapshot.Policy.ProjectID),
		deletions.TombstoneKey(string(deletions.DeletionTargetProject), snapshot.Policy.ProjectID),
		hierarchy.TenantKey(tenantID), deletions.TombstoneKey(string(deletions.DeletionTargetTenant), tenantID)}
	owners, err := repository.read(ctx, snapshot.ReadRevision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(owners.Values)
	for index, row := range owners.Values {
		isPrimary := index%2 == 0
		if (isPrimary && row == nil) || (!isPrimary && row != nil) {
			return []keyvalue.Condition{
				snapshot.Condition(),
				{Key: keys[index], ModRevision: keyvalue.RevisionOf(row)},
			}, nil
		}
	}
	return nil, nil
}
