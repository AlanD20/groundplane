package gitdelivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	groupExecutionKind = "git-delivery-group-execution"
	groupActivePrefix  = root + "active-groups/"
	groupExecutionPath = root + "group-executions/"
)

type GroupPhase string

const (
	GroupEnrolling GroupPhase = "enrolling"
	GroupBuilding  GroupPhase = "building"
	GroupDeploying GroupPhase = "deploying"
	GroupDraining  GroupPhase = "draining"
	GroupSucceeded GroupPhase = "succeeded"
	GroupFailed    GroupPhase = "failed"
)

type GroupInventory struct {
	GroupID, HostID                string
	Scope                          workexecution.Scope
	GroupDefinitionKey             string
	GroupRevision, DesiredRevision int64
	ReadRevision                   int64
	ServiceIDs                     []string
	Guards                         []keyvalue.Condition
}

type GroupSource struct {
	GroupRunMember
	BindingRevision int64  `json:"binding_revision"`
	ExpectedCommit  string `json:"expected_commit,omitempty"`
}

type GroupExecution struct {
	Group        GroupRun      `json:"group"`
	ReviewID     string        `json:"review_id"`
	Sources      []GroupSource `json:"sources"`
	Phase        GroupPhase    `json:"phase"`
	Enrolled     int           `json:"enrolled"`
	Settled      int           `json:"settled"`
	DeployTaskID string        `json:"deploy_task_id,omitempty"`
	ReleaseIDs   []string      `json:"release_ids,omitempty"`
	ErrorCode    string        `json:"error_code,omitempty"`
	CreatedAt    time.Time     `json:"created_at"`
	UpdatedAt    time.Time     `json:"updated_at"`
}

type GroupSourceSelection struct {
	ServiceID string `json:"service_id"`
	Commit    string `json:"commit"`
}

type GroupReviewSource struct {
	GroupSourceSelection
	BindingRevision int64 `json:"binding_revision"`
}

type GroupReview struct {
	ReviewID        string              `json:"review_id"`
	GroupID         string              `json:"group_id"`
	HostID          string              `json:"host_id"`
	GroupRevision   int64               `json:"group_revision"`
	DesiredRevision int64               `json:"desired_revision"`
	Sources         []GroupReviewSource `json:"sources"`
}

type GroupMutationAdmission interface {
	CheckMutation(context.Context, string) error
}

func (service *Service) ConfigureGroupMutationAdmission(admission GroupMutationAdmission) {
	service.groupMutationAdmission = admission
}

func (service *Service) checkGroupMutation(ctx context.Context) error {
	if service.groupMutationAdmission == nil || service.groupWriter.Load() == nil {
		return errs.New(errs.KindStateConflict, "Git Group delivery is not ready on this Controller")
	}
	return service.groupMutationAdmission.CheckMutation(ctx, "")
}

type groupRuntimeBridge interface {
	groupNativeBridge
	GitGroupInventory(context.Context, workexecution.Scope, string) (GroupInventory, error)
	GitGroupResult(context.Context, GroupDeployIntent, string) (TaskState, []string, keyvalue.Condition, error)
}

func groupExecutionKey(id string) string { return groupExecutionPath + id }
func groupActiveKey(id string) string    { return groupActivePrefix + id }
func groupStopKey(id string) string      { return root + "group-stops/" + id }

func (service *Service) ReviewGroupRun(ctx context.Context, scope workexecution.Scope, groupID string,
	selected []GroupSourceSelection,
) (GroupReview, error) {
	review, _, _, err := service.captureGroupReview(ctx, scope, groupID, selected, true)
	return review, err
}

// ScheduleGroupRun records the reviewed native Group inventory and all member
// binding revisions at one snapshot. Member enrollment rechecks its exact
// reviewed branch SHA before allowing a build.
func (service *Service) ScheduleGroupRun(ctx context.Context, scope workexecution.Scope, groupID, id, reviewID string,
	selected []GroupSourceSelection,
) (GroupExecution, error) {
	var empty GroupExecution
	if !validGroupRunScope(scope) || ids.Validate(ids.KindReleaseGroup, groupID) != nil ||
		ids.Validate(ids.KindOperation, id) != nil ||
		!validDigest(reviewID) ||
		len(selected) < 2 {
		return empty, groupChanged()
	}
	prior, _, _, err := service.repository.groupExecutionAt(ctx, id, 0)
	if err != nil {
		return empty, err
	}
	if prior != nil {
		return replayGroupExecution(*prior, scope, groupID, reviewID, selected)
	}
	if err := service.checkGroupMutation(ctx); err != nil {
		return empty, err
	}
	review, inventory, guards, err := service.captureGroupReview(ctx, scope, groupID, selected, false)
	if err != nil {
		return empty, err
	}
	if review.ReviewID != reviewID {
		return empty, groupChanged()
	}
	now := service.now().UTC()
	group := GroupRun{ID: id, GroupID: groupID, HostID: inventory.HostID, Scope: scope,
		GroupDefinitionKey: inventory.GroupDefinitionKey, GroupRevision: inventory.GroupRevision, DesiredRevision: inventory.DesiredRevision}
	sources := make([]GroupSource, 0, len(inventory.ServiceIDs))
	for _, source := range review.Sources {
		serviceID := source.ServiceID
		member := GroupRunMember{
			ServiceID: serviceID,
			RunID:     ids.DeriveAt(ids.KindOperation, now, id, "git-group-member/"+serviceID),
		}
		group.Members = append(group.Members, member)
		sources = append(
			sources,
			GroupSource{GroupRunMember: member, BindingRevision: source.BindingRevision, ExpectedCommit: source.Commit},
		)
	}
	execution := GroupExecution{
		Group:     group,
		ReviewID:  reviewID,
		Sources:   sources,
		Phase:     GroupEnrolling,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := service.repository.createGroupExecution(ctx, execution, guards, inventory.ReadRevision); err != nil {
		// A lost or concurrent commit may already have recorded this exact request.
		prior, _, _, readErr := service.repository.groupExecutionAt(ctx, id, 0)
		if readErr == nil && prior != nil {
			return replayGroupExecution(*prior, scope, groupID, reviewID, selected)
		}
		return empty, err
	}
	return execution, nil
}

func replayGroupExecution(prior GroupExecution, scope workexecution.Scope, groupID, reviewID string,
	selected []GroupSourceSelection,
) (GroupExecution, error) {
	if prior.Group.Scope != scope || prior.Group.GroupID != groupID {
		return GroupExecution{}, groupChanged()
	}
	if prior.ReviewID != reviewID || !sameGroupSelection(prior.Sources, selected) {
		return GroupExecution{}, errs.New(
			errs.KindIdempotencyMismatch,
			"Git Group request was already used for another review or source selection",
		)
	}
	return prior, nil
}

func (service *Service) captureGroupReview(ctx context.Context, scope workexecution.Scope, groupID string,
	selected []GroupSourceSelection, resolve bool,
) (GroupReview, GroupInventory, []keyvalue.Condition, error) {
	var empty GroupReview
	var noInventory GroupInventory
	bridge, ok := service.releases.(groupRuntimeBridge)
	if !ok || !validGroupRunScope(scope) || ids.Validate(ids.KindReleaseGroup, groupID) != nil {
		return empty, noInventory, nil, groupChanged()
	}
	inventory, err := bridge.GitGroupInventory(ctx, scope, groupID)
	if err != nil {
		return empty, noInventory, nil, err
	}
	if inventory.Scope != scope || inventory.GroupID != groupID || inventory.ReadRevision <= 0 ||
		len(inventory.ServiceIDs) < 2 || len(selected) != 0 && len(selected) != len(inventory.ServiceIDs) {
		return empty, noInventory, nil, groupChanged()
	}
	review := GroupReview{GroupID: groupID, HostID: inventory.HostID,
		GroupRevision: inventory.GroupRevision, DesiredRevision: inventory.DesiredRevision}
	guards := slices.Clone(inventory.Guards)
	for index, serviceID := range inventory.ServiceIDs {
		bound, err := service.repository.groupBindingAt(ctx, scope, serviceID, inventory.ReadRevision)
		if err != nil {
			return empty, noInventory, nil, err
		}
		var expected string
		if len(selected) != 0 {
			expected = selected[index].Commit
			if selected[index].ServiceID != serviceID || expected != "" && !commitPattern.MatchString(expected) {
				return empty, noInventory, nil, groupChanged()
			}
		}
		if resolve {
			expected, err = service.resolveObservedSource(ctx, bound.Binding, expected)
			if err != nil {
				return empty, noInventory, nil, err
			}
		}
		if !commitPattern.MatchString(expected) {
			return empty, noInventory, nil, groupChanged()
		}
		review.Sources = append(
			review.Sources,
			GroupReviewSource{
				GroupSourceSelection: GroupSourceSelection{ServiceID: serviceID, Commit: expected},
				BindingRevision:      bound.Revision,
			},
		)
		guards = append(guards, condition(bindingKey(serviceID), bound.Revision))
	}
	encoded, err := json.Marshal(struct {
		Scope  workexecution.Scope
		Review GroupReview
	}{scope, review})
	if err != nil {
		return empty, noInventory, nil, err
	}
	digest := sha256.Sum256(encoded)
	review.ReviewID = "sha256:" + hex.EncodeToString(digest[:])
	return review, inventory, guards, nil
}

func sameGroupSelection(sources []GroupSource, supplied []GroupSourceSelection) bool {
	if len(sources) != len(supplied) {
		return false
	}
	for index, source := range sources {
		if supplied[index].ServiceID != source.ServiceID || supplied[index].Commit != source.ExpectedCommit {
			return false
		}
	}
	return true
}

func (service *Service) GetGroupRun(
	ctx context.Context,
	scope workexecution.Scope,
	groupID, runID string,
) (GroupExecution, []Run, error) {
	if !validGroupRunScope(scope) || ids.Validate(ids.KindReleaseGroup, groupID) != nil ||
		ids.Validate(ids.KindOperation, runID) != nil {
		return GroupExecution{}, nil, groupChanged()
	}
	execution, _, at, err := service.repository.groupExecutionAt(ctx, runID, 0)
	if err != nil {
		return GroupExecution{}, nil, err
	}
	if execution == nil || execution.Group.Scope != scope || execution.Group.GroupID != groupID {
		return GroupExecution{}, nil, errs.New(errs.KindRequestNotFound, "Git Group deployment was not found")
	}
	var members []Run
	for index, source := range execution.Sources {
		view, err := service.repository.runAt(ctx, source.RunID, at)
		if errors.Is(err, errs.New(errs.KindRequestNotFound, "")) && index >= execution.Enrolled {
			continue
		}
		if err != nil || !hasExecutionMembership(*execution, index, view) {
			return GroupExecution{}, nil, groupChanged()
		}
		members = append(members, view.run)
	}
	return *execution, members, nil
}

func hasExecutionMembership(execution GroupExecution, index int, view runView) bool {
	source := execution.Sources[index]
	return view.group != nil && *view.group == execution.Group.membership(index) &&
		view.run.BindingRevision == source.BindingRevision &&
		runScope(view.run) == execution.Group.Scope &&
		view.run.Placement.HostID == execution.Group.HostID &&
		!view.run.Placement.Remote &&
		(source.ExpectedCommit == "" || source.ExpectedCommit == view.run.Commit)
}
