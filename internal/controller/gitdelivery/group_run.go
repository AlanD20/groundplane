package gitdelivery

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	groupRunKind    = "git-delivery-group-run"
	groupMemberKind = "git-delivery-group-member"
)

type GroupRunMember struct {
	ServiceID string `json:"service_id"`
	RunID     string `json:"run_id"`
}

// GroupRun freezes the ordered native group source before any member is dispatched.
// GroupDefinitionKey is obtained from the trusted native Group owner.
type GroupRun struct {
	ID                 string              `json:"id"`
	GroupID            string              `json:"group_id"`
	HostID             string              `json:"host_id"`
	Scope              workexecution.Scope `json:"scope"`
	GroupDefinitionKey string              `json:"group_definition_key"`
	GroupRevision      int64               `json:"group_revision"`
	DesiredRevision    int64               `json:"desired_revision"`
	Members            []GroupRunMember    `json:"members"`
}

type groupMembership struct {
	GroupRunID string              `json:"group_run_id"`
	Scope      workexecution.Scope `json:"scope"`
	Ordinal    int                 `json:"ordinal"`
	Member     GroupRunMember      `json:"member"`
}

func groupRunKey(id string) string        { return root + "group-runs/" + id }
func groupMemberKey(runID string) string  { return root + "group-members/" + runID }
func groupActivationKey(id string) string { return root + "group-activation/" + id }

func (group GroupRun) validate() error {
	if ids.Validate(ids.KindOperation, group.ID) != nil || ids.Validate(ids.KindReleaseGroup, group.GroupID) != nil ||
		ids.Validate(
			ids.KindHost,
			group.HostID,
		) != nil || !validGroupRunScope(group.Scope) || group.GroupRevision <= 0 ||
		group.DesiredRevision <= 0 || group.GroupDefinitionKey == "" || group.GroupDefinitionKey == groupRunKey(group.ID) ||
		len(group.Members) == 0 || len(group.Members) > release.MaximumGroupMembers {
		return errs.New(errs.KindValidationFailed, "Git group requires exact scope, definition and ordered membership")
	}
	services, runs := make(map[string]bool, len(group.Members)), make(map[string]bool, len(group.Members))
	for _, member := range group.Members {
		if ids.Validate(ids.KindService, member.ServiceID) != nil ||
			ids.Validate(ids.KindOperation, member.RunID) != nil ||
			member.RunID == group.ID ||
			services[member.ServiceID] ||
			runs[member.RunID] {
			return errs.New(errs.KindValidationFailed, "Git group identifies each Service and member Run exactly once")
		}
		services[member.ServiceID], runs[member.RunID] = true, true
	}
	return nil
}

func validGroupRunScope(scope workexecution.Scope) bool {
	return scope.Validate() == nil && scope.TenantID != "" && scope.ProjectID != "" && scope.EnvironmentID != ""
}

func runScope(run Run) workexecution.Scope {
	return workexecution.Scope{TenantID: run.Binding.TenantID, ProjectID: run.Binding.ProjectID,
		EnvironmentID: run.Binding.EnvironmentID}
}

func (group GroupRun) authority() []keyvalue.Condition {
	return []keyvalue.Condition{
		condition(group.GroupDefinitionKey, group.GroupRevision),
		condition(blueprints.EnvironmentBlueprintHeadKey(group.Scope.EnvironmentID), group.DesiredRevision),
	}
}

func (group GroupRun) membership(index int) groupMembership {
	return groupMembership{GroupRunID: group.ID, Scope: group.Scope, Ordinal: index + 1, Member: group.Members[index]}
}

func (group GroupRun) same(other GroupRun) bool {
	return group.ID == other.ID && group.GroupID == other.GroupID && group.Scope == other.Scope &&
		group.HostID == other.HostID && group.GroupDefinitionKey == other.GroupDefinitionKey &&
		group.GroupRevision == other.GroupRevision && group.DesiredRevision == other.DesiredRevision &&
		slices.Equal(group.Members, other.Members)
}

func decodeGroupMember(run Run, value *keyvalue.KeyValue, revision int64) (*groupMembership, error) {
	if value == nil {
		return nil, nil
	}
	member, err := recordcodec.Decode[groupMembership](value.Value, groupMemberKind)
	if err != nil || value.Key != groupMemberKey(run.ID) || value.ModRevision <= 0 || value.ModRevision > revision ||
		ids.Validate(ids.KindOperation, member.GroupRunID) != nil || member.Scope != runScope(run) ||
		member.Ordinal < 1 || member.Ordinal > release.MaximumGroupMembers ||
		member.Member != (GroupRunMember{ServiceID: run.Binding.ServiceID, RunID: run.ID}) {
		return nil, errs.New(errs.KindInternal, "Git Run has invalid Group membership")
	}
	return &member, nil
}

func (service *Service) RegisterGroupRun(ctx context.Context, group GroupRun) error {
	if err := group.validate(); err != nil {
		return err
	}
	return service.repository.registerGroupRun(ctx, group)
}

func (repository *Repository) registerGroupRun(ctx context.Context, group GroupRun) error {
	stored, _, _, err := repository.readGroupRun(ctx, group.ID)
	if err != nil {
		return err
	}
	if stored != nil {
		if !stored.same(group) {
			return groupChanged()
		}
		return nil
	}
	value, err := recordcodec.Encode(groupRunKind, group)
	if err != nil {
		return err
	}
	defer clear(value)
	guards := append(group.authority(), condition(groupRunKey(group.ID), 0), condition(groupEnrollmentKey(group.ID), 0))
	return repository.commitGroupOwnership(ctx, group, guards, []keyvalue.Mutation{put(groupRunKey(group.ID), value)})
}

func (repository *Repository) readGroupRun(ctx context.Context, id string) (*GroupRun, int64, int64, error) {
	key := groupRunKey(id)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	if err != nil {
		return nil, 0, 0, err
	}
	if read == nil || read.ReadRevision <= 0 || len(read.Values) != 1 {
		return nil, 0, 0, errs.New(errs.KindInternal, "Git group Run snapshot is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return nil, 0, read.ReadRevision, nil
	}
	group, err := recordcodec.Decode[GroupRun](value.Value, groupRunKind)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision ||
		group.ID != id || group.validate() != nil {
		return nil, 0, 0, errs.New(errs.KindInternal, "Git group Run has invalid durable capture")
	}
	return &group, value.ModRevision, read.ReadRevision, nil
}

func matchesGroupRunMember(group GroupRun, member GroupRunMember, view runView) bool {
	run := view.run
	return view.isLatest && view.head > 0 && view.rev > 0 && view.placementRevision > 0 &&
		run.Binding.ServiceID == member.ServiceID && run.ID == member.RunID && runScope(run) == group.Scope &&
		run.Placement.HostID == group.HostID && !run.Placement.Remote
}

func appendGroupMemberConditions(guards []keyvalue.Condition, view runView) []keyvalue.Condition {
	run := view.run
	return append(
		guards,
		condition(runKey(run.ID), view.rev),
		condition(placementKey(run.ID), view.placementRevision),
		condition(groupMemberKey(run.ID), view.groupRevision),
		condition(
			headKey(run.Binding.ServiceID),
			view.head,
		),
		condition(bindingKey(run.Binding.ServiceID), run.BindingRevision),
		condition(lockKey(run.Binding.ServiceID), view.lock),
	)
}

func (repository *Repository) commitGroupChange(ctx context.Context, guards []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) error {
	result, err := repository.store.Transact(ctx, guards, mutations)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return groupChanged()
	}
	return nil
}

func (repository *Repository) commitGroupOwnership(ctx context.Context, group GroupRun, guards []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) error {
	writes, err := gitgroupauthority.AppendMutations(
		mutations,
		gitgroupauthority.Environment(group.Scope.EnvironmentID),
	)
	if err != nil {
		return err
	}
	return repository.commitGroupChange(ctx, guards, writes)
}

func groupChanged() error {
	return errs.New(errs.KindStateConflict, "Git group membership, deployment source or activation authority changed")
}
