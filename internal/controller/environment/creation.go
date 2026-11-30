package environment

import (
	"context"
	componentrecord "github.com/AlanD20/groundplane/internal/infra/etcd/components"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	networkreservations "github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"net/http"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprovision"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	environmentCreationRoute           = "/environments"
	maximumEnvironmentCreationAttempts = 3
)

type environmentCreationRepository interface {
	GetProject(context.Context, string) (etcdstore.Versioned[hierarchyrecord.ProjectRecord], error)
	GetEnvironmentPoolRegistry(
		context.Context,
	) (etcdstore.Versioned[networkreservations.EnvironmentPoolRegistry], error)
	ResolveResourceHost(context.Context) (workexecution.Placement, error)
	PrepareEnvironmentCreation(
		context.Context,
		string,
		etcdstore.Versioned[hierarchyrecord.ProjectRecord],
		etcdstore.Versioned[networkreservations.EnvironmentPoolRegistry],
		hierarchyrecord.EnvironmentRecord,
		[]componentrecord.Record,
		environmentprovision.Input,
	) (workqueue.Change, error)
	PreparePreviewEnvironmentAllocation(
		context.Context, netip.Prefix, networkreservations.PreviewLeaseIdentity, string, int64,
	) (networkreservations.PreviewEnvironmentAllocation, error)
	PreparePreviewEnvironmentCreation(
		context.Context, string, etcdstore.Versioned[hierarchyrecord.ProjectRecord],
		networkreservations.PreviewEnvironmentAllocation, hierarchyrecord.EnvironmentRecord, []componentrecord.Record,
		environmentprovision.Input, []etcdstore.Condition,
	) (workqueue.Change, error)
}

type environmentCreationEvidence struct {
	candidate requestidempotency.ProtectedEvidence
	durable   idempotencyrecord.ProtectedIntentRecord
}

type environmentCreationIdempotency interface {
	Prepare(context.Context, CreateEnvironmentInput) (environmentCreationEvidence, error)
	ResolveExisting(
		context.Context,
		idempotencyrecord.IdempotencyLocator,
		environmentCreationEvidence,
	) (requestidempotency.Resolution, bool, error)
	ResolveKnown(
		context.Context,
		environmentCreationEvidence,
		etcd.IdempotencyTransactionResult,
	) (requestidempotency.Resolution, error)
	ResolveUnknown(
		context.Context,
		idempotencyrecord.IdempotencyLocator,
		environmentCreationEvidence,
		error,
	) (requestidempotency.Resolution, error)
}

type durableEnvironmentCreationIdempotency struct {
	coordinator *requestidempotency.Coordinator
	repository  *etcd.IdempotencyRepository
}

func NewDurableCreationIdempotency(
	coordinator *requestidempotency.Coordinator,
	repository *etcd.IdempotencyRepository,
) (*durableEnvironmentCreationIdempotency, error) {
	if coordinator == nil || repository == nil {
		return nil, errs.New(errs.KindInternal, "Environment creation idempotency is not configured")
	}
	return &durableEnvironmentCreationIdempotency{coordinator: coordinator, repository: repository}, nil
}

func (service *durableEnvironmentCreationIdempotency) Prepare(
	ctx context.Context,
	input CreateEnvironmentInput,
) (environmentCreationEvidence, error) {
	fields := []requestidempotency.Field{
		{Name: "after", Value: acceptedaction.AfterValue(input.After)},
		{Name: "name", Value: requestidempotency.String(input.Name)},
		{Name: "network_pool", Value: requestidempotency.String(input.NetworkPool)},
		{Name: "project_id", Value: requestidempotency.String(input.ProjectID)},
	}
	if input.preview != nil {
		fields = append(
			fields,
			requestidempotency.Field{Name: "preview_id", Value: requestidempotency.String(input.preview.ID)},
			requestidempotency.Field{
				Name:  "preview_generation",
				Value: requestidempotency.UnsignedInteger(input.preview.Generation),
			},
		)
	}
	version, digest, err := requestidempotency.Canonicalize(ctx, requestidempotency.CanonicalIntentV1{
		Method: http.MethodPost, Route: environmentCreationRoute,
		Scope: requestidempotency.Scope{Kind: requestidempotency.ScopeProject, ID: input.ProjectID},
		Query: requestidempotency.Object(),
		Body:  requestidempotency.JSONBody(requestidempotency.Object(fields...)),
	})
	if err != nil {
		return environmentCreationEvidence{}, err
	}
	defer digest.Destroy()
	candidate, err := service.coordinator.ProtectIntent(ctx, version, digest)
	if err != nil {
		return environmentCreationEvidence{}, err
	}
	durable, err := candidate.DurableRecord()
	if err != nil {
		return environmentCreationEvidence{}, err
	}
	return environmentCreationEvidence{candidate: candidate, durable: durable}, nil
}

func (service *durableEnvironmentCreationIdempotency) ResolveExisting(
	ctx context.Context,
	locator idempotencyrecord.IdempotencyLocator,
	evidence environmentCreationEvidence,
) (requestidempotency.Resolution, bool, error) {
	return service.coordinator.ResolveExisting(ctx, service.repository, locator, evidence.candidate)
}

func (service *durableEnvironmentCreationIdempotency) ResolveKnown(
	ctx context.Context,
	evidence environmentCreationEvidence,
	result etcd.IdempotencyTransactionResult,
) (requestidempotency.Resolution, error) {
	return service.coordinator.ResolveKnown(ctx, evidence.candidate, result)
}

func (service *durableEnvironmentCreationIdempotency) ResolveUnknown(
	ctx context.Context,
	locator idempotencyrecord.IdempotencyLocator,
	evidence environmentCreationEvidence,
	original error,
) (requestidempotency.Resolution, error) {
	return service.coordinator.ResolveUnknown(ctx, service.repository, locator, evidence.candidate, original)
}

type environmentCreationService struct {
	accepted        *acceptedaction.Submitter
	volumeRoot      string
	environmentPool netip.Prefix
	repository      environmentCreationRepository
	idempotency     environmentCreationIdempotency
	now             func() time.Time
}

func NewCreationService(
	volumeRoot string,
	environmentPool string,
	repository environmentCreationRepository,
	idempotency environmentCreationIdempotency,
	accepted *acceptedaction.Submitter,
) (*environmentCreationService, error) {
	if repository == nil || idempotency == nil || accepted == nil {
		return nil, errs.New(errs.KindInternal, "Environment creation service is not configured")
	}
	if err := environmentpath.ValidateRoot(volumeRoot); err != nil {
		return nil, err
	}
	root, err := ipam.ParseIPv4Prefix(environmentPool)
	if err != nil {
		return nil, errs.New(errs.KindValidationFailed, "Controller environment pool is invalid")
	}
	return &environmentCreationService{
		volumeRoot: volumeRoot, environmentPool: root,
		repository: repository, idempotency: idempotency, accepted: accepted, now: time.Now,
	}, nil
}

func (service *environmentCreationService) CreateEnvironment(
	ctx context.Context,
	input CreateEnvironmentInput,
	idempotencyKey string,
) (idempotencyrecord.IdempotencyResponse, error) {
	return service.createEnvironment(ctx, input, idempotencyKey)
}

func (service *environmentCreationService) createEnvironment(
	ctx context.Context, input CreateEnvironmentInput, idempotencyKey string,
) (idempotencyrecord.IdempotencyResponse, error) {
	if ctx == nil {
		return idempotencyrecord.IdempotencyResponse{}, errs.New(
			errs.KindInternal,
			"Environment creation context is required",
		)
	}
	for attempt := 0; attempt < maximumEnvironmentCreationAttempts; attempt++ {
		response, err := service.createEnvironmentOnce(ctx, input, idempotencyKey)
		if err == nil {
			return response, nil
		}
		kind, ok := errs.KindOf(err)
		if !ok || kind != errs.KindStateConflict || attempt == maximumEnvironmentCreationAttempts-1 {
			return idempotencyrecord.IdempotencyResponse{}, err
		}
	}
	return idempotencyrecord.IdempotencyResponse{}, errs.New(
		errs.KindInternal,
		"Environment creation retry bound was not enforced",
	)
}

func (service *environmentCreationService) createEnvironmentOnce(
	ctx context.Context,
	input CreateEnvironmentInput,
	idempotencyKey string,
) (idempotencyrecord.IdempotencyResponse, error) {
	if err := ValidateEnvironmentCreateInput(input); err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	evidence, err := service.idempotency.Prepare(ctx, input)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	defer clear(evidence.durable.Ciphertext)
	locator := idempotencyrecord.IdempotencyLocator{
		ScopeKind: idempotencyrecord.IdempotencyScopeProject, ScopeID: input.ProjectID,
		Method: http.MethodPost, Route: environmentCreationRoute, Key: idempotencyKey,
	}
	resolution, existing, err := service.idempotency.ResolveExisting(ctx, locator, evidence)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	if existing {
		if resolution.Kind != requestidempotency.ResolutionReplay {
			return idempotencyrecord.IdempotencyResponse{}, errs.New(
				errs.KindInternal,
				"Environment creation replay resolution is invalid",
			)
		}
		return cloneIdempotencyResponse(resolution.Response), nil
	}
	project, err := service.repository.GetProject(ctx, input.ProjectID)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	if project.Record.ID != input.ProjectID || project.Record.Kind != hierarchyrecord.ProjectKindTenant {
		return idempotencyrecord.IdempotencyResponse{}, errs.New(errs.KindProjectNotFound, "project was not found")
	}
	at := service.now().UTC()
	environmentID := ids.New(ids.KindEnvironment)
	task := workexecution.Task{
		ID:         ids.New(ids.KindTask),
		Actor:      workexecution.OperatorActor,
		Action:     workexecution.ActionCreate,
		TargetID:   environmentID,
		TargetName: input.Name,
		Scope: workexecution.Scope{
			TenantID:      project.Record.TenantID,
			ProjectID:     project.Record.ID,
			EnvironmentID: environmentID,
		},
		After: append(
			[]string(nil),
			input.After...),
		CreatedAt: at,
		UpdatedAt: at,
		Deadline:  at.Add(acceptedaction.QueueTimeout),
	}
	submission := acceptedaction.Submission{Task: task, Kind: "environment-create",
		Locator: locator, Intent: evidence.durable, Evidence: evidence.candidate}
	if input.preview != nil {
		submission.Kind, submission.Guards = previewCreationKind, input.preview.Guards
		owner, err := preparePreviewEnvironmentOwner(task, input, idempotencyKey)
		if err != nil {
			return idempotencyrecord.IdempotencyResponse{}, err
		}
		defer etcdstore.ClearMutationValues(owner.Mutations)
		submission.Publication = owner
		return acceptedaction.Submit(ctx, service.accepted, submission,
			acceptedPreviewCreation{Input: input, Authority: *input.preview})
	}
	return acceptedaction.Submit(ctx, service.accepted, submission, input)
}

func (service *environmentCreationService) AcceptedPreparations() []taskdependencies.Registration {
	return []taskdependencies.Registration{
		acceptedaction.Registration(service.accepted, "environment-create",
			workexecution.ActionCreate, ids.KindEnvironment, service.prepareAcceptedCreation),
		acceptedaction.Registration(service.accepted, previewCreationKind,
			workexecution.ActionCreate, ids.KindEnvironment, service.prepareAcceptedPreviewCreation),
	}
}

func (service *environmentCreationService) prepareAcceptedCreation(ctx context.Context, snapshot workqueue.TaskSnapshot,
	_ int64, at time.Time, input CreateEnvironmentInput,
) (taskdependencies.Prepared, error) {
	task := snapshot.Task
	project, err := service.repository.GetProject(ctx, input.ProjectID)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if project.Record.ID != task.Scope.ProjectID || project.Record.TenantID != task.Scope.TenantID ||
		project.Record.Kind != hierarchyrecord.ProjectKindTenant {
		return taskdependencies.Prepared{}, errs.New(
			errs.KindStateConflict,
			"Environment parent changed after creation was accepted",
		)
	}
	poolRegistry, allocation, networkPool, err := service.prepareEnvironmentCIDR(ctx, task, input)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if input.preview != nil {
		defer etcdstore.ClearMutationValues(allocation.Authority.Mutations)
	}
	environment, err := hierarchyrecord.NewProvisioningEnvironment(
		service.volumeRoot,
		project.Record,
		task.TargetID,
		input.Name,
		networkPool,
		task.ID,
		at,
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	components, err := newInitialEnvironmentComponents(environment.ID, task.CreatedAt)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	placement, err := service.repository.ResolveResourceHost(ctx)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	capture := environmentprovision.Input{
		TaskID:      task.ID,
		WorkItemID:  ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "environment-work"),
		PlanID:      ids.DeriveAt(ids.KindPlan, task.CreatedAt, task.ID, "environment-plan"),
		Scope:       task.Scope,
		HostID:      placement.HostID,
		VolumeRoot:  service.volumeRoot,
		Environment: environment,
		CreatedAt:   at,
	}
	_, item, err := capture.Work()
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	deadline := acceptedaction.ExecutionDeadline(task, at, environmentprovision.WorkTimeout)
	item.Deadline = deadline
	task.Intent = *item.Input
	task.ExpectedItems = 1
	task.UpdatedAt = at
	var authority workqueue.Change
	if input.preview != nil {
		authority, err = service.repository.PreparePreviewEnvironmentCreation(
			ctx, service.volumeRoot, project, allocation, environment, components, capture, input.preview.Guards,
		)
	} else {
		authority, err = service.repository.PrepareEnvironmentCreation(
			ctx, service.volumeRoot, project, poolRegistry, environment, components, capture,
		)
	}
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	return taskdependencies.Prepared{Task: task, Graph: []workexecution.Item{item}, Authority: authority}, nil
}

func newInitialEnvironmentComponents(environmentID string, at time.Time) ([]componentrecord.Record, error) {
	components := make([]componentrecord.Record, 0, 2)
	for _, kind := range []core.ComponentKind{
		core.ComponentKindIngressCaddy,
		core.ComponentKindEdgeCloudflare,
	} {
		record, err := componentrecord.NewRecord(core.Component{
			ID:      ids.DeriveAt(ids.KindComponent, at, environmentID, "initial-"+string(kind)),
			Owner:   core.ComponentOwnerEnvironment,
			OwnerID: environmentID,
			Kind:    kind,
			Enabled: false,
		})
		if err != nil {
			return nil, err
		}
		components = append(components, record)
	}
	return components, nil
}
