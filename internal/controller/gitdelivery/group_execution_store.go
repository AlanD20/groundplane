package gitdelivery

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func (execution GroupExecution) validate() error {
	if execution.Group.validate() != nil || !validDigest(execution.ReviewID) ||
		len(execution.Sources) != len(execution.Group.Members) ||
		execution.Enrolled < 0 ||
		execution.Enrolled > len(execution.Sources) ||
		execution.Settled < 0 ||
		execution.Settled > len(execution.Sources) ||
		!recordcodec.IsCanonicalUTC(execution.CreatedAt) ||
		!recordcodec.IsCanonicalUTC(execution.UpdatedAt) ||
		execution.UpdatedAt.Before(execution.CreatedAt) ||
		execution.DeployTaskID != "" && ids.Validate(ids.KindTask, execution.DeployTaskID) != nil {
		return groupChanged()
	}
	for index, source := range execution.Sources {
		if source.GroupRunMember != execution.Group.Members[index] || source.BindingRevision <= 0 ||
			!commitPattern.MatchString(source.ExpectedCommit) {
			return groupChanged()
		}
	}
	if len(execution.ReleaseIDs) != 0 {
		if len(execution.ReleaseIDs) != len(execution.Sources) ||
			execution.Phase != GroupDeploying && execution.Phase != GroupSucceeded {
			return groupChanged()
		}
		for _, id := range execution.ReleaseIDs {
			if ids.Validate(ids.KindDeployment, id) != nil {
				return groupChanged()
			}
		}
	}
	switch execution.Phase {
	case GroupEnrolling:
		if execution.Settled != 0 || execution.DeployTaskID != "" || execution.ErrorCode != "" {
			return groupChanged()
		}
	case GroupBuilding:
		if execution.Enrolled != len(execution.Sources) || execution.Settled != 0 || execution.DeployTaskID != "" {
			return groupChanged()
		}
	case GroupDeploying, GroupSucceeded:
		if execution.Enrolled != len(execution.Sources) || execution.DeployTaskID == "" ||
			execution.Phase == GroupSucceeded &&
				(execution.Settled != len(execution.Sources) || len(execution.ReleaseIDs) == 0 || execution.ErrorCode != "") {
			return groupChanged()
		}
	case GroupDraining, GroupFailed:
		if execution.ErrorCode == "" || execution.Phase == GroupFailed && execution.Settled != len(execution.Sources) {
			return groupChanged()
		}
	default:
		return groupChanged()
	}
	return nil
}

func (repository *Repository) createGroupExecution(ctx context.Context, execution GroupExecution,
	guards []keyvalue.Condition, at int64,
) error {
	if err := execution.validate(); err != nil {
		return err
	}
	group := execution.Group
	frozen, err := recordcodec.Encode(groupRunKind, group)
	if err != nil {
		return err
	}
	defer clear(frozen)
	progress, err := recordcodec.Encode(groupExecutionKind, execution)
	if err != nil {
		return err
	}
	defer clear(progress)
	guards, err = exactGroupConditions(slices.Concat(guards, group.authority(), []keyvalue.Condition{
		condition(groupRunKey(group.ID), 0), condition(groupExecutionKey(group.ID), 0),
		condition(
			groupActiveKey(group.ID),
			0,
		), condition(groupEnrollmentKey(group.ID), 0), condition(groupStopKey(group.ID), 0),
	}), at)
	if err != nil {
		return err
	}
	return repository.commitGroupOwnership(ctx, group, guards, []keyvalue.Mutation{
		put(
			groupRunKey(group.ID),
			frozen,
		), put(groupExecutionKey(group.ID), progress), put(groupActiveKey(group.ID), []byte(group.ID)),
	})
}

func (repository *Repository) groupExecutionAt(
	ctx context.Context,
	id string,
	at int64,
) (*GroupExecution, int64, int64, error) {
	key := groupExecutionKey(id)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: at})
	if err != nil {
		return nil, 0, 0, err
	}
	if read == nil || read.ReadRevision <= 0 || at > 0 && read.ReadRevision != at || len(read.Values) != 1 {
		return nil, 0, 0, groupChanged()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return nil, 0, read.ReadRevision, nil
	}
	execution, err := recordcodec.Decode[GroupExecution](value.Value, groupExecutionKind)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision ||
		execution.Group.ID != id || execution.validate() != nil {
		return nil, 0, 0, groupChanged()
	}
	return &execution, value.ModRevision, read.ReadRevision, nil
}

func (repository *Repository) groupBindingAt(
	ctx context.Context,
	scope workexecution.Scope,
	serviceID string,
	at int64,
) (BindingSnapshot, error) {
	key := bindingKey(serviceID)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: at})
	if err != nil {
		return BindingSnapshot{}, err
	}
	if read == nil || read.ReadRevision != at || len(read.Values) != 1 {
		return BindingSnapshot{}, groupChanged()
	}
	defer keyvalue.ClearValues(read.Values)
	bound, err := decodeBinding(read.Values[0], serviceID)
	if err != nil {
		return BindingSnapshot{}, err
	}
	binding := bound.Binding
	if bound.Revision <= 0 || bound.Revision > at || read.Values[0].Key != key ||
		binding.TenantID != scope.TenantID || binding.ProjectID != scope.ProjectID || binding.EnvironmentID != scope.EnvironmentID {
		return BindingSnapshot{}, groupChanged()
	}
	return bound, nil
}

func (repository *Repository) saveGroupExecution(ctx context.Context, next GroupExecution, revision int64,
	guards []keyvalue.Condition, mutations []keyvalue.Mutation,
) error {
	if revision <= 0 || next.validate() != nil {
		return groupChanged()
	}
	value, err := recordcodec.Encode(groupExecutionKind, next)
	if err != nil {
		return err
	}
	defer clear(value)
	id := next.Group.ID
	guards = append(slices.Clone(guards), condition(groupExecutionKey(id), revision))
	mutations = append(slices.Clone(mutations), put(groupExecutionKey(id), value))
	if next.Phase == GroupSucceeded || next.Phase == GroupFailed {
		mutations = append(mutations, remove(groupActiveKey(id)))
	}
	return repository.commitGroupChange(ctx, guards, mutations)
}

func (repository *Repository) groupSourceCurrent(ctx context.Context, group GroupRun, at int64) (bool, error) {
	guards := group.authority()
	keys := []string{guards[0].Key, guards[1].Key}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: at})
	if err != nil {
		return false, err
	}
	if read == nil || read.ReadRevision != at || len(read.Values) != len(keys) {
		return false, groupChanged()
	}
	defer keyvalue.ClearValues(read.Values)
	for index, value := range read.Values {
		if value == nil || value.Key != keys[index] || value.ModRevision != guards[index].ModRevision {
			return false, nil
		}
	}
	return true, nil
}
