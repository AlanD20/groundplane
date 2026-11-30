package gitdelivery

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

const groupFetchStageKind = "git-delivery-group-fetch-stage"

type groupFetchStage struct {
	GroupRunID       string               `json:"group_run_id"`
	Member           GroupDeployMember    `json:"member"`
	ReadRevision     int64                `json:"read_revision"`
	WriterGeneration uint64               `json:"writer_generation,omitempty"`
	Guards           []keyvalue.Condition `json:"guards"`
}

func groupFetchStageKey(groupRunID, memberRunID string) string {
	return root + "group-fetch-stages/" + groupRunID + "/" + memberRunID
}

// StageGroupFetchReceipt retains one exact verified member proof with a bounded
// transaction. Until all related writers share the activation fence, the stage
// is evidence only and every original condition still gates native admission.
func (service *Service) StageGroupFetchReceipt(ctx context.Context, groupRunID, memberRunID string,
	verify GroupFetchVerifier,
) error {
	if ids.Validate(ids.KindOperation, groupRunID) != nil || ids.Validate(ids.KindOperation, memberRunID) != nil ||
		verify == nil {
		return groupChanged()
	}
	repository := service.repository
	group, sourceRevision, at, err := repository.readGroupRun(ctx, groupRunID)
	if err != nil {
		return err
	}
	if group == nil {
		return groupChanged()
	}
	index := slices.IndexFunc(group.Members, func(member GroupRunMember) bool { return member.RunID == memberRunID })
	if index < 0 {
		return groupChanged()
	}
	enrollment, source, err := repository.groupEnrollmentAt(ctx, group.ID, at)
	if err != nil {
		return err
	}
	if enrollment.ModRevision == 0 || source != sourceRevision {
		return groupChanged()
	}
	view, err := repository.runAt(ctx, memberRunID, at)
	if err != nil {
		return err
	}
	if !matchesGroupRunMember(*group, group.Members[index], view) || view.group == nil ||
		*view.group != group.membership(index) || view.groupRevision <= sourceRevision ||
		view.groupRevision >= enrollment.ModRevision {
		return groupChanged()
	}
	member, memberGuards, err := service.captureGroupDeployMember(ctx, view, verify)
	if err != nil {
		return err
	}
	epochs, err := gitgroupauthority.ReadAt(ctx, repository.store, at,
		gitgroupauthority.Environment(group.Scope.EnvironmentID), gitgroupauthority.Tenant(group.Scope.TenantID))
	if err != nil {
		return err
	}
	groupGuards := append(group.authority(), enrollment, condition(groupRunKey(group.ID), sourceRevision),
		condition(groupActivationKey(group.ID), 0))
	guards, err := exactGroupConditions(slices.Concat(groupGuards, memberGuards, epochs), at)
	if err != nil {
		return err
	}
	return repository.writeGroupFetchStage(ctx, groupFetchStage{GroupRunID: group.ID, Member: member,
		ReadRevision: at, Guards: guards})
}

func (repository *Repository) writeGroupFetchStage(ctx context.Context, stage groupFetchStage) error {
	key := groupFetchStageKey(stage.GroupRunID, stage.Member.RunID)
	read, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: stage.ReadRevision},
	)
	if err != nil {
		return err
	}
	if read == nil || read.ReadRevision != stage.ReadRevision || len(read.Values) != 1 {
		return groupChanged()
	}
	defer keyvalue.ClearValues(read.Values)
	_, err = repository.persistGroupFetchStage(ctx, stage, read.Values[0])
	return err
}

func (repository *Repository) persistGroupFetchStages(ctx context.Context, stages []groupFetchStage, at int64) (
	[]keyvalue.Condition, error,
) {
	keys := make([]string, len(stages))
	for index, stage := range stages {
		keys[index] = groupFetchStageKey(stage.GroupRunID, stage.Member.RunID)
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: at})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != at || len(read.Values) != len(keys) {
		return nil, groupChanged()
	}
	defer keyvalue.ClearValues(read.Values)
	guards := make([]keyvalue.Condition, 0, len(keys))
	for index, stage := range stages {
		guard, err := repository.persistGroupFetchStage(ctx, stage, read.Values[index])
		if err != nil {
			return nil, err
		}
		guards = append(guards, guard)
	}
	return guards, nil
}

func (repository *Repository) persistGroupFetchStage(
	ctx context.Context,
	stage groupFetchStage,
	value *keyvalue.KeyValue,
) (
	keyvalue.Condition, error,
) {
	key := groupFetchStageKey(stage.GroupRunID, stage.Member.RunID)
	if value != nil {
		prior, err := recordcodec.Decode[groupFetchStage](value.Value, groupFetchStageKind)
		if err != nil || value.Key != key || value.ModRevision <= prior.ReadRevision ||
			value.ModRevision > stage.ReadRevision || prior.GroupRunID != stage.GroupRunID || prior.Member != stage.Member {
			return keyvalue.Condition{}, groupChanged()
		}
	}
	encoded, err := recordcodec.Encode(groupFetchStageKind, stage)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer clear(encoded)
	result, err := repository.store.Transact(ctx, append(slices.Clone(stage.Guards), condition(key, revision(value))),
		[]keyvalue.Mutation{put(key, encoded)})
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if !result.Succeeded || result.Revision <= stage.ReadRevision {
		return keyvalue.Condition{}, groupChanged()
	}
	return condition(key, result.Revision), nil
}
