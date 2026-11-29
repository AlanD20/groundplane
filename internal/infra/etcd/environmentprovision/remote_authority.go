package environmentprovision

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// CaptureRemoteAuthority checks the selected executor and Environment at the
// Deploy publication view. Directory existence is observed by native Work
// before dependent effects are admitted.
func (repository *Repository) CaptureRemoteAuthority(
	ctx context.Context,
	input RemoteInput,
) ([]keyvalue.Condition, error) {
	if err := input.Validate(); err != nil {
		return nil, err
	}
	return repository.remoteConditions(ctx, input, input.Source.ReadRevision)
}

// ReadyRemoteForHost guards admission and Start. Recovery uses the retained
// capture and cleanup source instead of acquiring new forward authority.
func (repository *Repository) ReadyRemoteForHost(ctx context.Context, view workqueue.View,
	executor workexecution.Identity,
) (RemoteInput, workqueue.Change, error) {
	input, capture, err := repository.LoadRemote(ctx, view)
	if err != nil {
		return RemoteInput{}, workqueue.Change{}, err
	}
	if executor != input.Executor || !view.Task.Task.PublicationComplete || view.Task.Task.Stop != nil {
		return RemoteInput{}, workqueue.Change{}, remoteDirectoryConflict(
			"remote directory work belongs to another Deploy or executor",
		)
	}
	guards, err := repository.remoteConditions(ctx, input, view.ReadRevision)
	if err != nil {
		return RemoteInput{}, workqueue.Change{}, err
	}
	return input, workqueue.Change{Conditions: append(guards, capture)}, nil
}

func (repository *Repository) remoteConditions(ctx context.Context, input RemoteInput,
	revision int64,
) ([]keyvalue.Condition, error) {
	if revision < input.Source.ReadRevision {
		return nil, invalidRemoteInput()
	}
	local, err := hostbindings.ReadLocalIdentity(ctx, repository.store, revision)
	if err != nil {
		return nil, err
	}
	if local.Record == input.Executor.HostID {
		return nil, remoteDirectoryConflict("destination directory work requires a remote Host")
	}
	binding, err := hostbindings.Read(ctx, repository.store, input.Executor.AgentID, revision)
	if err != nil {
		return nil, err
	}
	if binding.Binding.HostID != input.Executor.HostID {
		return nil, remoteDirectoryConflict("destination directory Host binding changed")
	}
	guards, err := repository.remoteHierarchyConditions(ctx, input, revision)
	if err != nil {
		return nil, err
	}
	hostKey := remotehosts.Key(input.Executor.HostID)
	executorKey := workqueue.ExecutorKey(input.Executor)
	read, err := repository.readRemoteSnapshot(ctx, []string{hostKey, executorKey}, revision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	host, executor := read.Values[0], read.Values[1]
	if host == nil || executor == nil {
		return nil, remoteDirectoryConflict("destination directory executor is no longer enrolled")
	}
	enrollment, err := remotehosts.DecodeHost(input.Executor.HostID, host.Value)
	if err != nil {
		return nil, err
	}
	registered, err := workqueue.DecodeExecutor(executor.Value)
	if err != nil {
		return nil, err
	}
	if enrollment.Agent == nil || enrollment.Agent.AgentID != input.Executor.AgentID ||
		registered.Identity != input.Executor || registered.ProcessGeneration != input.ProcessGeneration ||
		!slices.Contains(registered.Operations, workexecution.Environment) {
		return nil, remoteDirectoryConflict("destination directory Agent process changed")
	}
	guards = append(guards, binding.Conditions...)
	return append(guards, keyvalue.Condition{Key: hostKey, ModRevision: host.ModRevision},
		keyvalue.Condition{Key: executorKey, ModRevision: executor.ModRevision},
		keyvalue.Condition{Key: hostbindings.LocalIdentityKey(), ModRevision: local.Revision}), nil
}

func (repository *Repository) remoteHierarchyConditions(ctx context.Context, input RemoteInput,
	revision int64,
) ([]keyvalue.Condition, error) {
	scope, source := input.Scope, input.Source
	guards := []keyvalue.Condition{
		{Key: hierarchy.EnvironmentKey(scope.EnvironmentID), ModRevision: source.EnvironmentRevision},
		{Key: hierarchy.ProjectKey(scope.ProjectID), ModRevision: source.ProjectRevision},
		{Key: hierarchy.TenantKey(scope.TenantID), ModRevision: source.TenantRevision},
		{Key: blueprints.EnvironmentBlueprintHeadKey(scope.EnvironmentID), ModRevision: source.DesiredRevision},
		{Key: hierarchy.EnvironmentMutationEpochKey(scope.EnvironmentID), ModRevision: source.EpochRevision},
		{Key: deletions.TombstoneKey("environment", scope.EnvironmentID)},
		{Key: deletions.TombstoneKey("project", scope.ProjectID)},
		{Key: deletions.TombstoneKey("tenant", scope.TenantID)},
		{Key: deletions.TombstoneKey("service", input.ServiceID)},
	}
	keys := make([]string, len(guards))
	for index, guard := range guards {
		keys[index] = guard.Key
	}
	read, err := repository.readRemoteSnapshot(ctx, keys, revision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	for index, guard := range guards {
		if keyvalue.RevisionOf(read.Values[index]) != guard.ModRevision {
			return nil, remoteDirectoryConflict("destination directory hierarchy, desired revision, or epoch changed")
		}
	}
	environment, err := hierarchy.DecodeEnvironment(read.Values[0].Value)
	if err != nil {
		return nil, err
	}
	project, err := hierarchy.DecodeProject(read.Values[1].Value)
	if err != nil {
		return nil, err
	}
	tenant, err := hierarchy.DecodeTenant(read.Values[2].Value)
	if err != nil {
		return nil, err
	}
	epoch, err := backupruntime.DecodeEnvironmentMutationEpochRecord(read.Values[4].Value)
	if err != nil {
		return nil, err
	}
	if environment != input.Environment || project.ID != scope.ProjectID || project.TenantID != scope.TenantID ||
		project.Kind != hierarchy.ProjectKindTenant || project.DeletionTaskID != "" ||
		tenant.ID != scope.TenantID || tenant.DeletionTaskID != "" || epoch.EnvironmentID != scope.EnvironmentID {
		return nil, remoteDirectoryConflict("destination directory no longer matches the captured Environment")
	}
	return guards, nil
}

func (repository *Repository) readRemoteSnapshot(ctx context.Context, keys []string,
	revision int64,
) (*keyvalue.GetManyResult, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return nil, err
	}
	if revision <= 0 {
		return nil, invalidRemoteInput()
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, remoteDirectoryConflict("destination directory snapshot is unavailable")
	}
	if read.ReadRevision != revision || len(read.Values) != len(keys) {
		keyvalue.ClearValues(read.Values)
		return nil, remoteDirectoryConflict("destination directory snapshot is incomplete")
	}
	for index, value := range read.Values {
		if value != nil && (value.Key != keys[index] || value.ModRevision <= 0 || value.ModRevision > revision) {
			keyvalue.ClearValues(read.Values)
			return nil, remoteDirectoryConflict("destination directory snapshot has inconsistent revisions")
		}
	}
	return read, nil
}
