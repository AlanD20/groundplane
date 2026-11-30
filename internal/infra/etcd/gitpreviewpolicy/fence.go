package gitpreviewpolicy

import (
	"context"
	"slices"

	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// Conditions binds each future native effect to the exact reviewed policy and
// live authority. ReadRevision pins the operation's read, while comparisons
// reject rotation, revocation, policy replacement and scope deletion at commit.
func (repository *Repository) Conditions(ctx context.Context, snapshot Snapshot) ([]keyvalue.Condition, error) {
	if !snapshot.Found() || snapshot.ReadRevision < snapshot.Revision {
		return nil, changed()
	}
	current, err := repository.Lookup(ctx, snapshot.Policy.ProjectID, snapshot.ReadRevision)
	if err != nil {
		return nil, err
	}
	if current != snapshot {
		return nil, changed()
	}
	authority, err := repository.authority(ctx, current.Policy, current.ReadRevision)
	if err != nil {
		return nil, err
	}
	return append(authority, current.Condition()), nil
}

func (repository *Repository) authority(
	ctx context.Context,
	decision policy.Policy,
	at int64,
) ([]keyvalue.Condition, error) {
	scope := githubconnection.Scope{Kind: decision.Source.ScopeKind, ID: decision.Source.ScopeID}
	connection, guards, err := repository.connections.ActiveFenceAt(
		ctx, scope, decision.Source.ConnectionID, decision.Source.Generation, at,
	)
	if err != nil {
		return nil, err
	}
	if connection.Record.InstallationID != decision.Source.InstallationID || connection.ReadRevision != at {
		return nil, changed()
	}
	projectKey := hierarchy.ProjectKey(decision.ProjectID)
	tombstoneKey := deletions.TombstoneKey(string(deletions.DeletionTargetProject), decision.ProjectID)
	read, err := repository.read(ctx, at, projectKey, tombstoneKey)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] == nil || read.Values[1] != nil {
		return nil, changed()
	}
	project, err := hierarchy.DecodeProject(read.Values[0].Value)
	if err != nil || project.ID != decision.ProjectID {
		return nil, corrupt()
	}
	if project.Kind != hierarchy.ProjectKindTenant || project.TenantID != decision.TenantID ||
		project.DeletionTaskID != "" {
		return nil, changed()
	}
	for _, guard := range []keyvalue.Condition{
		{Key: projectKey, ModRevision: read.Values[0].ModRevision}, {Key: tombstoneKey},
	} {
		if !slices.Contains(guards, guard) {
			guards = append(guards, guard)
		}
	}
	return guards, nil
}
