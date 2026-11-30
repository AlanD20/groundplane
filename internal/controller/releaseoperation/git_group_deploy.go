package releaseoperation

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/core/releasegroup"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/imageoperations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasegroups"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const gitGroupDeployRoute = "/release-groups/{id}/git-deploy"

// GitGroupDeployInput is the Controller-only input to one native Group Task.
// Group and desired revisions identify the approved Group and configuration.
type GitGroupDeployInput struct {
	Scope           workexecution.Scope    `json:"scope"`
	GroupID         string                 `json:"group_id"`
	RequestID       string                 `json:"request_id"`
	GroupRevision   int64                  `json:"group_revision"`
	DesiredRevision int64                  `json:"desired_revision"`
	HostID          string                 `json:"host_id"`
	Members         []GitGroupDeployMember `json:"members"`
}

type GitGroupDeployMember struct {
	ServiceID        string `json:"service_id"`
	Image            string `json:"image"`
	FetchTaskID      string `json:"fetch_task_id"`
	ConfigDigest     string `json:"config_digest"`
	ServingReleaseID string `json:"serving_release_id"`
}

// DeployReleaseGroupForGitGuarded admits local Git delivery through the native
// Release Group graph. The caller's activation fence and authority are compared
// in the same transaction as the protected native Task and receipt.
func (service *Service) DeployReleaseGroupForGitGuarded(ctx context.Context, input GitGroupDeployInput,
	fence keyvalue.Condition, authority []keyvalue.Condition,
) (idempotency.IdempotencyResponse, error) {
	var empty idempotency.IdempotencyResponse
	if err := input.validate(); err != nil {
		return empty, err
	}
	if fence.Key == "" || fence.Prefix || fence.ModRevision <= 0 || len(authority) == 0 {
		return empty, invalidGitGroupDeploy()
	}
	key := "git.group.deploy." + input.RequestID
	locator, protected, durable, replay, err := service.begin(ctx, input.Scope.EnvironmentID,
		http.MethodPost, gitGroupDeployRoute, input.GroupID, key, gitGroupDeployBody(input))
	if err != nil {
		return empty, err
	}
	if replay != nil {
		return *replay, nil
	}
	defer protected.Destroy()
	defer clear(durable.Ciphertext)
	scope, err := service.ledger.LoadPlanningScope(ctx, input.Scope.EnvironmentID)
	if err != nil {
		return empty, err
	}
	group, err := service.groups.GetAtRevision(ctx, input.GroupID, scope.ReadRevision)
	if err != nil {
		return empty, err
	}
	if scope.Tenant.Record.ID != input.Scope.TenantID || scope.Project.Record.ID != input.Scope.ProjectID ||
		scope.Compose.Revision != input.DesiredRevision || group.Group.EnvironmentID != input.Scope.EnvironmentID ||
		group.Revision != input.GroupRevision {
		return empty, staleGitGroupDeploy()
	}
	if err := releasegroup.ValidateMemberImages(group.Group, input.memberImages()); err != nil {
		return empty, err
	}
	host, err := service.ledger.ReadGroupReleaseHost(ctx, scope.ReadRevision)
	if err != nil {
		return empty, err
	}
	if host.Binding.HostID != input.HostID {
		return empty, staleGitGroupDeploy()
	}
	guards := append([]keyvalue.Condition{fence,
		{Key: releasegroups.ReleaseGroupRecordKey(input.GroupID), ModRevision: group.Revision},
		{Key: blueprints.EnvironmentBlueprintHeadKey(input.Scope.EnvironmentID), ModRevision: scope.Compose.Revision},
	}, authority...)
	guards = append(guards, host.Conditions...)
	for _, member := range input.Members {
		guard, err := service.readGitGroupFetch(ctx, input, member, scope.ReadRevision)
		if err != nil {
			return empty, err
		}
		guards = append(guards, guard)
	}
	return publishReleaseRequest(
		ctx,
		service,
		input.Scope,
		input.GroupID,
		group.Group.Name,
		workexecution.ActionDeploy,
		"group-git-deploy",
		nil,
		input,
		locator,
		durable,
		protected,
		input.retainTask,
		guards...)
}

func (input GitGroupDeployInput) retainTask(task workexecution.Task) (workqueue.Change, error) {
	if task.Scope != input.Scope || task.TargetID != input.GroupID || task.Action != workexecution.ActionDeploy {
		return workqueue.Change{}, invalidGitGroupDeploy()
	}
	return workqueue.PrepareGitGroupTaskRetention(task.ID, input.RequestID)
}

// ReadDeployReleaseGroupForGitReceipt reads the same protected intent even if
// the Group was removed. An absent receipt returns its atomic comparison.
func (service *Service) ReadDeployReleaseGroupForGitReceipt(ctx context.Context,
	input GitGroupDeployInput,
) (*idempotency.IdempotencyResponse, keyvalue.Condition, error) {
	if err := input.validate(); err != nil {
		return nil, keyvalue.Condition{}, err
	}
	return service.readDeployReceipt(ctx, input.Scope.EnvironmentID, input.GroupID, gitGroupDeployRoute,
		"git.group.deploy."+input.RequestID, gitGroupDeployBody(input))
}

func (service *Service) prepareAcceptedGitGroupDeploy(ctx context.Context, task workqueue.TaskSnapshot,
	revision int64, _ time.Time, input GitGroupDeployInput,
) (taskdependencies.Prepared, error) {
	var empty taskdependencies.Prepared
	if err := input.validate(); err != nil {
		return empty, err
	}
	if task.Task.TargetID != input.GroupID || task.Task.Scope != input.Scope {
		return empty, staleGitGroupDeploy()
	}
	ctx = imagefence.WithScope(ctx)
	scope, err := service.ledger.LoadPlanningScopeAtRevision(ctx, input.Scope.EnvironmentID, revision)
	if err != nil {
		return empty, err
	}
	group, err := service.groups.GetAtRevision(ctx, input.GroupID, scope.ReadRevision)
	if err != nil {
		return empty, err
	}
	if scope.Compose.Revision != input.DesiredRevision || group.Revision != input.GroupRevision {
		return empty, staleGitGroupDeploy()
	}
	images, err := selectGroupDeployImages(group.Group, "", input.memberImages())
	if err != nil {
		return empty, err
	}
	planning, err := service.ledger.LoadPlanningServices(ctx, scope, group.Group.Order)
	if err != nil {
		return empty, err
	}
	candidates := make([]releaseCandidateInput, len(planning))
	for index, member := range input.Members {
		projection := planning[index].Projection
		if projection.ServingReleaseID != member.ServingReleaseID || projection.ActiveOperationID != "" ||
			member.ServingReleaseID == "" &&
				(projection.CurrentSuccessfulReleaseID != "" || projection.ServingSlot != "") {
			return empty, staleGitPredecessor()
		}
		candidate, err := service.deployCandidate(ctx, scope, planning[index], "", "",
			domain.OnFailure(group.Group.OnFailure), images[index].reference)
		if err != nil {
			return empty, err
		}
		candidate.gitPredecessor = &GitPredecessor{HostID: input.HostID, ServingReleaseID: member.ServingReleaseID}
		candidate.gitGroupImageID = member.ConfigDigest
		candidates[index] = candidate
	}
	return service.prepareGroupWork(ctx, scope, group, candidates, task)
}

func (service *Service) readGitGroupFetch(ctx context.Context, input GitGroupDeployInput,
	member GitGroupDeployMember, revision int64,
) (keyvalue.Condition, error) {
	fetch, _, err := service.queue.ReadTask(ctx, member.FetchTaskID, revision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	task := fetch.Task
	if task.Action != workexecution.ActionFetch || task.TargetID != input.HostID || task.Scope != input.Scope ||
		task.TargetName != member.Image || task.AcceptedIntent == nil || len(task.After) != 0 ||
		task.Outcome != workexecution.Succeeded || task.FinishedAt == nil || !task.PublicationComplete ||
		task.CollectionStartedAt != nil {
		return keyvalue.Condition{}, staleGitGroupFetch()
	}
	operation, err := service.ledger.ReadGroupReleaseFetch(ctx, task.ID, revision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	record := operation.Record
	reference, err := record.Input.Reference()
	if err != nil || reference != task.Intent || record.Phase != imageoperations.Finished ||
		record.Outcome != workexecution.Succeeded || record.Input.Action != workexecution.ActionFetch ||
		record.Input.Placement.HostID != input.HostID || record.Input.Fetch == nil ||
		record.Input.Fetch.Requested != member.Image || record.ImageID != member.ConfigDigest {
		return keyvalue.Condition{}, staleGitGroupFetch()
	}
	// A successful operation cannot be rewritten, and its input pruning
	// requires Task collection. Comparing the uncollected Task covers both
	// rows without adding a second comparison per Group member.
	return keyvalue.Condition{Key: workqueue.TaskKey(task.ID), ModRevision: fetch.Revision}, nil
}

func (input GitGroupDeployInput) validate() error {
	invalidRevisions := input.GroupRevision <= 0 || input.DesiredRevision <= 0
	validScope := ids.Validate(ids.KindTenant, input.Scope.TenantID) == nil &&
		ids.Validate(ids.KindProject, input.Scope.ProjectID) == nil &&
		ids.Validate(ids.KindEnvironment, input.Scope.EnvironmentID) == nil
	if !validScope || ids.Validate(ids.KindReleaseGroup, input.GroupID) != nil ||
		ids.Validate(ids.KindOperation, input.RequestID) != nil ||
		ids.Validate(ids.KindHost, input.HostID) != nil ||
		invalidRevisions ||
		len(input.Members) < releasegroup.MinimumMembers ||
		len(input.Members) > releasegroup.MaximumMembers {
		return invalidGitGroupDeploy()
	}
	fetched := make(map[string]struct{}, len(input.Members))
	for _, member := range input.Members {
		serviceID, _, err := remotefetch.ParseGitReference(member.Image)
		if err != nil || serviceID != member.ServiceID || !workloadimage.LocalIDValid(member.ConfigDigest) ||
			ids.Validate(ids.KindTask, member.FetchTaskID) != nil ||
			!(GitPredecessor{HostID: input.HostID, ServingReleaseID: member.ServingReleaseID}).valid() {
			return invalidGitGroupDeploy()
		}
		if _, duplicate := fetched[member.FetchTaskID]; duplicate {
			return invalidGitGroupDeploy()
		}
		fetched[member.FetchTaskID] = struct{}{}
	}
	return nil
}

func (input GitGroupDeployInput) memberImages() []releasegroup.MemberImage {
	images := make([]releasegroup.MemberImage, len(input.Members))
	for index, member := range input.Members {
		images[index] = releasegroup.MemberImage{ServiceID: member.ServiceID, Reference: member.Image}
	}
	return images
}

func gitGroupDeployBody(input GitGroupDeployInput) requestidempotency.Body {
	values := make([]requestidempotency.Value, len(input.Members))
	for index, member := range input.Members {
		values[index] = requestidempotency.Object(
			requestidempotency.Field{Name: "service_id", Value: requestidempotency.String(member.ServiceID)},
			requestidempotency.Field{Name: "image", Value: requestidempotency.String(member.Image)},
			requestidempotency.Field{Name: "fetch_task_id", Value: requestidempotency.String(member.FetchTaskID)},
			requestidempotency.Field{Name: "config_digest", Value: requestidempotency.String(member.ConfigDigest)},
			requestidempotency.Field{
				Name:  "serving_release_id",
				Value: requestidempotency.String(member.ServingReleaseID),
			},
		)
	}
	return requestidempotency.JSONBody(requestidempotency.Object(
		requestidempotency.Field{Name: "tenant_id", Value: requestidempotency.String(input.Scope.TenantID)},
		requestidempotency.Field{Name: "project_id", Value: requestidempotency.String(input.Scope.ProjectID)},
		requestidempotency.Field{Name: "request_id", Value: requestidempotency.String(input.RequestID)},
		requestidempotency.Field{
			Name:  "group_revision",
			Value: requestidempotency.String(strconv.FormatInt(input.GroupRevision, 10)),
		},
		requestidempotency.Field{
			Name:  "desired_revision",
			Value: requestidempotency.String(strconv.FormatInt(input.DesiredRevision, 10)),
		},
		requestidempotency.Field{Name: "host_id", Value: requestidempotency.String(input.HostID)},
		requestidempotency.Field{Name: "members", Value: requestidempotency.List(values...)},
	))
}

func invalidGitGroupDeploy() error {
	return errs.New(errs.KindValidationFailed, "Git Group deployment requires exact captured member and Host authority")
}

func staleGitGroupDeploy() error {
	return errs.New(errs.KindStateConflict, "Git Group deployment configuration or Host changed after approval")
}

func staleGitGroupFetch() error {
	return errs.New(errs.KindStateConflict, "Git Group image Fetch does not match its captured member, image, or Host")
}
