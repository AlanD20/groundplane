package remoteimage

import (
	"context"
	"net/http"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	intent "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/internal/infra/registryimages"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const managedGitRoute = "/internal/git-delivery/hosts/{id}/images/fetch"

// GitFetchInput carries the unchanged binding of one verified Git build.
// Authority contains the Git run's admission conditions, never client input.
type GitFetchInput struct {
	Scope            workexecution.Scope
	TaskID           string
	ServiceID        string
	RequestID        string
	HostID           string
	ServingReleaseID string
	Image            string
	Authority        []keyvalue.Condition
}

type ManagedGitDependencies struct {
	ResolveImage func(context.Context, string, string) (imagefetch.Plan, registryimages.GitManifest, error)
	Ready        func(hostID, agentID string, processGeneration [16]byte, hostRevision int64) bool
	Placement    func(context.Context, GitFetchInput, int64) ([]keyvalue.Condition, error)
	// Authorize binds the current Git run, connection, binding and verified
	// digest at the same storage revision as the selected serving Host.
	Authorize func(context.Context, GitFetchInput, int64) ([]keyvalue.Condition, error)
}

// ConfigureManagedGit enables private Git Fetch during startup. The public
// host entry point never consumes these ports or creates managed work.
func (service *Service) ConfigureManagedGit(deps ManagedGitDependencies) error {
	if service.managedGit != nil || deps.ResolveImage == nil || deps.Ready == nil ||
		deps.Placement == nil || deps.Authorize == nil {
		return errs.New(errs.KindValidationFailed, "managed Git Fetch requires complete registry and Host authority")
	}
	service.managedGit = &deps
	return nil
}

func (service *Service) FetchManagedGit(ctx context.Context,
	input GitFetchInput,
) (idempotency.IdempotencyResponse, error) {
	locator, protected, err := service.protectGitFetch(ctx, input)
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	defer protected.Destroy()
	prior, found, err := service.intents.ResolveOperationRootExisting(ctx, service.replays, locator, protected)
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	if found {
		return intent.CloneResponse(prior.Response), nil
	}
	if len(input.Authority) == 0 {
		return idempotency.IdempotencyResponse{}, errs.New(
			errs.KindValidationFailed, "managed Git Fetch requires captured Git run authority",
		)
	}
	local, err := hostbindings.ReadLocalIdentity(ctx, service.reader, 0)
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	selected, err := service.resolveGit(ctx, input, local.ReadRevision)
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	now := time.Now().UTC()
	task := workexecution.Task{
		ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor, Action: workexecution.ActionFetch,
		Scope: input.Scope, TargetID: input.HostID, TargetName: input.Image, CreatedAt: now,
		UpdatedAt: now, Deadline: now.Add(acceptedaction.QueueTimeout),
	}
	durable, err := protected.DurableRecord()
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	defer clear(durable.Ciphertext)
	guards := append(append([]keyvalue.Condition(nil), input.Authority...), selected.Conditions...)
	return acceptedaction.Submit(ctx, service.submitter, acceptedaction.Submission{
		Task: task, Kind: remotefetch.Kind, Locator: locator, Intent: durable, Evidence: protected, Guards: guards,
	}, acceptedFetch{
		Executor: selected.Identity,
		Image:    input.Image,
		Git: &acceptedGitFetch{
			ServiceID:        input.ServiceID,
			RequestID:        input.RequestID,
			ServingReleaseID: input.ServingReleaseID,
		},
	})
}

func (service *Service) ReadManagedGitFetchReceipt(ctx context.Context, input GitFetchInput,
) (*idempotency.IdempotencyResponse, keyvalue.Condition, error) {
	locator, protected, err := service.protectGitFetch(ctx, input)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	defer protected.Destroy()
	prior, found, err := service.intents.ResolveOperationRootExisting(ctx, service.replays, locator, protected)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	if found {
		response := intent.CloneResponse(prior.Response)
		return &response, keyvalue.Condition{}, nil
	}
	key, err := idempotency.IdempotencyMarkerKey(locator)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	return nil, keyvalue.Condition{Key: key}, nil
}

func (service *Service) protectGitFetch(
	ctx context.Context, input GitFetchInput,
) (idempotency.IdempotencyLocator, intent.ProtectedEvidence, error) {
	if err := validateGitInput(input); err != nil {
		return idempotency.IdempotencyLocator{}, intent.ProtectedEvidence{}, err
	}
	locator := idempotency.IdempotencyLocator{
		ScopeKind: idempotency.IdempotencyScopeEnvironment, ScopeID: input.Scope.EnvironmentID,
		Method: http.MethodPost, Route: managedGitRoute, Key: "git.fetch." + input.RequestID,
	}
	version, digest, err := intent.Canonicalize(ctx, intent.CanonicalIntentV1{
		Method: locator.Method,
		Route:  locator.Route,
		Scope:  intent.Scope{Kind: intent.ScopeEnvironment, ID: locator.ScopeID},
		Path:   []intent.PathBinding{{Name: "id", Value: input.HostID}},
		Query:  intent.Object(),
		Body: intent.JSONBody(intent.Object(
			intent.Field{Name: "tenant_id", Value: intent.String(input.Scope.TenantID)},
			intent.Field{Name: "project_id", Value: intent.String(input.Scope.ProjectID)},
			intent.Field{Name: "environment_id", Value: intent.String(input.Scope.EnvironmentID)},
			intent.Field{Name: "service_id", Value: intent.String(input.ServiceID)},
			intent.Field{Name: "request_id", Value: intent.String(input.RequestID)},
			intent.Field{Name: "serving_release_id", Value: intent.String(input.ServingReleaseID)},
			intent.Field{Name: "image", Value: intent.String(input.Image)},
		)),
	})
	if err != nil {
		return locator, intent.ProtectedEvidence{}, err
	}
	defer digest.Destroy()
	protected, err := service.intents.ProtectIntent(ctx, version, digest)
	return locator, protected, err
}

func validateGitInput(input GitFetchInput) error {
	serviceID, requestID, err := remotefetch.ParseGitReference(input.Image)
	if err != nil {
		return err
	}
	if serviceID != input.ServiceID || requestID != input.RequestID ||
		input.Scope.TenantID == "" || input.Scope.ProjectID == "" || input.Scope.EnvironmentID == "" ||
		input.Scope.Validate() != nil || ids.Validate(ids.KindHost, input.HostID) != nil ||
		input.TaskID != "" && ids.Validate(ids.KindTask, input.TaskID) != nil ||
		ids.Validate(ids.KindDeployment, input.ServingReleaseID) != nil {
		return errs.New(errs.KindValidationFailed, "managed Git Fetch requires exact Service, Host and build scope")
	}
	return nil
}

func (service *Service) resolveGit(ctx context.Context, input GitFetchInput,
	revision int64,
) (hostplacement.Snapshot, error) {
	if service.managedGit == nil {
		return hostplacement.Snapshot{}, errs.New(errs.KindStateConflict, "managed remote Git Fetch is unavailable")
	}
	if err := validateGitInput(input); err != nil {
		return hostplacement.Snapshot{}, err
	}
	selected, err := service.placement.ResolveRemote(ctx, input.HostID, revision, workexecution.RemoteImage)
	if err != nil {
		return hostplacement.Snapshot{}, err
	}
	enrollmentKey := remotehosts.Key(input.HostID)
	enrollmentIndex := slices.IndexFunc(selected.Conditions, func(condition keyvalue.Condition) bool {
		return condition.Key == enrollmentKey
	})
	if enrollmentIndex < 0 || !service.managedGit.Ready(input.HostID, selected.Identity.AgentID,
		selected.ProcessGeneration, selected.Conditions[enrollmentIndex].ModRevision) {
		return hostplacement.Snapshot{}, errs.New(
			errs.KindAgentReadinessChanged,
			"remote Agent has no verified managed Git path",
		)
	}
	guards, err := service.managedGit.Placement(ctx, input, revision)
	if err != nil {
		return hostplacement.Snapshot{}, err
	}
	if len(guards) == 0 {
		return hostplacement.Snapshot{}, conflict()
	}
	authority, err := service.managedGit.Authorize(ctx, input, revision)
	if err != nil {
		return hostplacement.Snapshot{}, err
	}
	if len(authority) == 0 {
		return hostplacement.Snapshot{}, conflict()
	}
	selected.Conditions = append(selected.Conditions, guards...)
	selected.Conditions = append(selected.Conditions, authority...)
	return selected, nil
}

func gitFetchPlan(ctx context.Context, deps *ManagedGitDependencies, task workexecution.Task,
	request acceptedGitFetch, architecture string,
) (imagefetch.Plan, *remoteimages.GitAuthority, error) {
	plan, manifest, err := deps.ResolveImage(ctx, task.TargetName, architecture)
	if err != nil {
		return imagefetch.Plan{}, nil, err
	}
	blobs := make([]remoteimages.GitBlob, len(manifest.Blobs))
	for index, blob := range manifest.Blobs {
		blobs[index] = remoteimages.GitBlob{Digest: blob.Digest, Size: blob.Size}
	}
	return plan, &remoteimages.GitAuthority{
		Scope: task.Scope, ServiceID: request.ServiceID, RequestID: request.RequestID,
		ServingReleaseID: request.ServingReleaseID, ManifestSize: manifest.Size, Blobs: blobs,
	}, nil
}

func gitPlanInput(plan remoteimages.Plan) GitFetchInput {
	return GitFetchInput{
		Scope: plan.Git.Scope, TaskID: plan.TaskID, ServiceID: plan.Git.ServiceID, RequestID: plan.Git.RequestID,
		ServingReleaseID: plan.Git.ServingReleaseID, HostID: plan.Executor.HostID, Image: plan.Image.Requested,
	}
}

func (service *Service) gitPlanGuards(ctx context.Context,
	plan keyvalue.Versioned[remoteimages.Plan],
) ([]keyvalue.Condition, error) {
	if plan.Record.Git == nil {
		return nil, nil
	}
	selected, err := service.resolveGit(ctx, gitPlanInput(plan.Record), plan.ReadRevision)
	if err != nil {
		return nil, err
	}
	if selected.Identity != plan.Record.Executor {
		return nil, conflict()
	}
	return selected.Conditions, nil
}
