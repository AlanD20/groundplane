package network

import (
	"context"
	"encoding/json"
	"errors"
	blueprints "github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	zonerecord "github.com/AlanD20/groundplane/internal/infra/etcd/zones"
	"net/http"
	"time"

	"github.com/AlanD20/groundplane/internal/common/composekey"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/zonedns"
	"github.com/AlanD20/groundplane/internal/controller/desiredrevision"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	zoneCreationRoute           = "/zones"
	maximumZoneCreationAttempts = 3
)

type zoneCreationRepository interface {
	InitializeEnvironmentDesiredState(
		context.Context,
		string,
		idempotencyrecord.IdempotencyLocator,
		idempotencyrecord.ProtectedIntentRecord,
		time.Time,
	) error
	GetEnvironmentDesiredInput(
		context.Context,
		string,
	) (etcdstore.Versioned[projectionrecord.EnvironmentDesiredInput], bool, error)
	GetEnvironment(context.Context, string) (etcdstore.Versioned[hierarchyrecord.EnvironmentRecord], error)
	GetProject(context.Context, string) (etcdstore.Versioned[hierarchyrecord.ProjectRecord], error)
	GetEnvironmentComposeProjection(
		context.Context,
		string,
	) (etcdstore.Versioned[projectionrecord.EnvironmentComposeProjection], bool, error)
	ClaimEnvironmentBlueprintStage(
		context.Context,
		blueprints.EnvironmentBlueprintStageClaimRequest,
	) (blueprints.EnvironmentBlueprintStageClaim, error)
	StageEnvironmentBlueprintRevision(
		context.Context,
		blueprints.EnvironmentBlueprintStageRequest,
	) (blueprints.EnvironmentBlueprintSeal, error)
	PublishEnvironmentZoneDesiredRevisionDirect(
		context.Context,
		etcd.EnvironmentZoneDesiredPublication,
	) (etcd.IdempotencyTransactionResult, error)
}

type zoneCreationEvidence struct {
	candidate requestidempotency.ProtectedEvidence
	durable   idempotencyrecord.ProtectedIntentRecord
}

type zoneCreationIdempotency interface {
	Prepare(context.Context, apiTypes.ZoneCreate) (zoneCreationEvidence, error)
	ResolveExisting(
		context.Context,
		idempotencyrecord.IdempotencyLocator,
		zoneCreationEvidence,
	) (requestidempotency.Resolution, bool, error)
	ResolveKnown(
		context.Context,
		zoneCreationEvidence,
		etcd.IdempotencyTransactionResult,
	) (requestidempotency.Resolution, error)
	ResolveUnknown(
		context.Context,
		idempotencyrecord.IdempotencyLocator,
		zoneCreationEvidence,
		error,
	) (requestidempotency.Resolution, error)
	MatchesStaged(context.Context, zoneCreationEvidence, idempotencyrecord.ProtectedIntentRecord) (bool, error)
}

type durableZoneCreationIdempotency struct {
	coordinator *requestidempotency.Coordinator
	repository  requestidempotency.EvidenceRepository
}

func newDurableZoneCreationIdempotency(
	coordinator *requestidempotency.Coordinator,
	repository requestidempotency.EvidenceRepository,
) (*durableZoneCreationIdempotency, error) {
	if coordinator == nil || repository == nil {
		return nil, errs.New(errs.KindInternal, "Zone creation idempotency is not configured")
	}
	return &durableZoneCreationIdempotency{coordinator: coordinator, repository: repository}, nil
}

func (service *durableZoneCreationIdempotency) Prepare(
	ctx context.Context,
	input apiTypes.ZoneCreate,
) (zoneCreationEvidence, error) {
	version, digest, err := requestidempotency.Canonicalize(ctx, requestidempotency.CanonicalIntentV1{
		Method: http.MethodPost,
		Route:  zoneCreationRoute,
		Scope: requestidempotency.Scope{
			Kind: requestidempotency.ScopeEnvironment,
			ID:   input.EnvironmentID,
		},
		Query: requestidempotency.Object(),
		Body: requestidempotency.JSONBody(requestidempotency.Object(
			requestidempotency.Field{Name: "environment_id", Value: requestidempotency.String(input.EnvironmentID)},
			requestidempotency.Field{Name: "internal", Value: requestidempotency.Bool(input.Internal)},
			requestidempotency.Field{Name: "allow_gp_dns", Value: requestidempotency.Bool(input.AllowGPDNS)},
			requestidempotency.Field{Name: "name", Value: requestidempotency.String(input.Name)},
			requestidempotency.Field{Name: "subnet", Value: requestidempotency.String(input.Subnet)},
		)),
	})
	if err != nil {
		return zoneCreationEvidence{}, err
	}
	defer digest.Destroy()
	candidate, err := service.coordinator.ProtectIntent(ctx, version, digest)
	if err != nil {
		return zoneCreationEvidence{}, err
	}
	durable, err := candidate.DurableRecord()
	if err != nil {
		return zoneCreationEvidence{}, err
	}
	return zoneCreationEvidence{candidate: candidate, durable: durable}, nil
}

func (service *durableZoneCreationIdempotency) ResolveExisting(
	ctx context.Context,
	locator idempotencyrecord.IdempotencyLocator,
	evidence zoneCreationEvidence,
) (requestidempotency.Resolution, bool, error) {
	return service.coordinator.ResolveExisting(ctx, service.repository, locator, evidence.candidate)
}

func (service *durableZoneCreationIdempotency) ResolveKnown(
	ctx context.Context,
	evidence zoneCreationEvidence,
	result etcd.IdempotencyTransactionResult,
) (requestidempotency.Resolution, error) {
	return service.coordinator.ResolveKnown(ctx, evidence.candidate, result)
}

func (service *durableZoneCreationIdempotency) ResolveUnknown(
	ctx context.Context,
	locator idempotencyrecord.IdempotencyLocator,
	evidence zoneCreationEvidence,
	original error,
) (requestidempotency.Resolution, error) {
	return service.coordinator.ResolveUnknown(ctx, service.repository, locator, evidence.candidate, original)
}

func (service *durableZoneCreationIdempotency) MatchesStaged(
	ctx context.Context,
	evidence zoneCreationEvidence,
	existing idempotencyrecord.ProtectedIntentRecord,
) (bool, error) {
	return service.coordinator.MatchesDurable(ctx, evidence.candidate, existing)
}

type zoneCreationService struct {
	repository  zoneCreationRepository
	idempotency zoneCreationIdempotency
	deletions   *zoneDeletionService
	impacts     *zoneRemovalImpactService
	now         func() time.Time
}

func newZoneCreationService(
	repository zoneCreationRepository,
	idempotency zoneCreationIdempotency,
) (*zoneCreationService, error) {
	if repository == nil || idempotency == nil {
		return nil, errs.New(errs.KindInternal, "Zone creation service is not configured")
	}
	return &zoneCreationService{repository: repository, idempotency: idempotency, now: time.Now}, nil
}

func (service *zoneCreationService) CreateZone(
	ctx context.Context,
	input apiTypes.ZoneCreate,
	idempotencyKey string,
) (idempotencyrecord.IdempotencyResponse, error) {
	return service.createZone(ctx, input, idempotencyKey, 0, nil)
}

func (service *zoneCreationService) createZone(ctx context.Context, input apiTypes.ZoneCreate, idempotencyKey string,
	baselineHead int64, guards []etcdstore.Condition,
) (idempotencyrecord.IdempotencyResponse, error) {
	if ctx == nil {
		return idempotencyrecord.IdempotencyResponse{}, errs.New(errs.KindInternal, "Zone creation context is required")
	}
	if err := validateZoneCreationInput(input); err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	for attempt := 0; attempt < maximumZoneCreationAttempts; attempt++ {
		response, err := service.createZoneOnce(ctx, input, idempotencyKey, baselineHead, guards)
		if err == nil {
			return response, nil
		}
		kind, ok := errs.KindOf(err)
		if !ok || kind != errs.KindStateConflict || attempt == maximumZoneCreationAttempts-1 {
			return idempotencyrecord.IdempotencyResponse{}, err
		}
	}
	return idempotencyrecord.IdempotencyResponse{}, errs.New(
		errs.KindInternal,
		"Zone creation retry bound was not enforced",
	)
}

func (service *zoneCreationService) createZoneOnce(
	ctx context.Context,
	input apiTypes.ZoneCreate,
	idempotencyKey string,
	baselineHead int64,
	guards []etcdstore.Condition,
) (idempotencyrecord.IdempotencyResponse, error) {
	evidence, err := service.idempotency.Prepare(ctx, input)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	defer clear(evidence.durable.Ciphertext)
	locator := idempotencyrecord.IdempotencyLocator{
		ScopeKind: idempotencyrecord.IdempotencyScopeEnvironment,
		ScopeID:   input.EnvironmentID,
		Method:    http.MethodPost,
		Route:     zoneCreationRoute,
		Key:       idempotencyKey,
	}
	resolution, existing, err := service.idempotency.ResolveExisting(ctx, locator, evidence)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	if existing {
		if resolution.Kind != requestidempotency.ResolutionReplay {
			return idempotencyrecord.IdempotencyResponse{}, errs.New(
				errs.KindInternal,
				"Zone creation replay resolution is invalid",
			)
		}
		return cloneIdempotencyResponse(resolution.Response), nil
	}
	if len(guards) == 0 {
		if err := service.repository.InitializeEnvironmentDesiredState(ctx, input.EnvironmentID, locator, evidence.durable, service.now().UTC()); err != nil {
			return idempotencyrecord.IdempotencyResponse{}, err
		}
	} else if baselineHead == 0 {
		initializer, supported := service.repository.(zoneDesiredInitializer)
		if !supported {
			return idempotencyrecord.IdempotencyResponse{}, errs.New(errs.KindInternal, "Guarded Zone initialization is unavailable")
		}
		baselineHead, err = initializer.InitializeEnvironmentDesiredStateGuarded(ctx, input.EnvironmentID,
			locator, evidence.durable, service.now().UTC(), guards)
		if err != nil {
			return idempotencyrecord.IdempotencyResponse{}, err
		}
	}
	projection, found, err := service.repository.GetEnvironmentComposeProjection(ctx, input.EnvironmentID)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	if !found {
		return idempotencyrecord.IdempotencyResponse{}, errs.New(
			errs.KindStateConflict,
			"Environment desired initialization is incomplete",
		)
	}
	environment, err := service.repository.GetEnvironment(ctx, input.EnvironmentID)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	project, err := service.repository.GetProject(ctx, environment.Record.ProjectID)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	if environment.ReadRevision <= 0 || projection.ReadRevision != environment.ReadRevision ||
		project.ReadRevision != environment.ReadRevision {
		return idempotencyrecord.IdempotencyResponse{}, errs.New(
			errs.KindStateConflict,
			"Zone creation hierarchy changed during selection",
		)
	}
	if environment.Record.ProvisioningState != hierarchyrecord.EnvironmentProvisioningReady ||
		environment.Record.ID != input.EnvironmentID ||
		projection.Record.EnvironmentID != input.EnvironmentID ||
		project.Record.ID != environment.Record.ProjectID {
		return idempotencyrecord.IdempotencyResponse{}, errs.New(
			errs.KindStateConflict,
			"Zone creation requires a ready Environment hierarchy",
		)
	}
	environmentPool, err := ipam.ParseIPv4Prefix(environment.Record.NetworkPool)
	if err != nil || environmentPool.String() != environment.Record.NetworkPool {
		return idempotencyrecord.IdempotencyResponse{}, errs.New(
			errs.KindInternal,
			"Environment network pool is invalid",
		)
	}
	requestedSubnet, _ := ipam.ParseIPv4Prefix(input.Subnet)
	if requestedSubnet.Bits() < environmentPool.Bits() || !environmentPool.Contains(requestedSubnet.Addr()) {
		return idempotencyrecord.IdempotencyResponse{}, errs.New(
			errs.KindValidationFailed,
			"Zone subnet must be inside the Environment network pool",
		)
	}
	expectedHeadRevision := projection.Revision
	if len(guards) > 0 {
		if expectedHeadRevision <= 0 || expectedHeadRevision != baselineHead {
			return idempotencyrecord.IdempotencyResponse{}, errs.New(
				errs.KindStateConflict,
				"Zone creation desired baseline changed",
			)
		}
		guards, err = etcdstore.MergeExactGuards(guards, []etcdstore.Condition{{
			Key: blueprints.EnvironmentBlueprintHeadKey(input.EnvironmentID), ModRevision: baselineHead,
		}})
		if err != nil {
			return idempotencyrecord.IdempotencyResponse{}, err
		}
	}
	renderGeneration := projection.Record.RenderGeneration + 1
	previousRevisionID := projection.Record.RevisionID
	if renderGeneration == 0 {
		return idempotencyrecord.IdempotencyResponse{}, errs.New(
			errs.KindStateConflict,
			"Environment render generation is exhausted",
		)
	}
	createdAt := service.now().UTC()
	claim, err := desiredrevision.Claim(ctx, service.repository, desiredrevision.ClaimInput{
		EnvironmentID: input.EnvironmentID, CandidateTaskID: ids.New(ids.KindTask),
		Locator: locator, Intent: evidence.durable,
		MatchExistingIntent: func(matchContext context.Context, existing idempotencyrecord.ProtectedIntentRecord) (bool, error) {
			return service.idempotency.MatchesStaged(matchContext, evidence, existing)
		},
		BaselineHeadRevision: expectedHeadRevision, Guards: guards,
		SourceKind:       blueprints.EnvironmentBlueprintSourceMutation,
		RenderGeneration: renderGeneration,
		CreatedAt:        createdAt,
	})
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	allocator, err := desiredrevision.NewBlueprintIdentityAllocator(claim)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	ownerKind := core.ZoneOwnerEnvironment
	ownerID := environment.Record.ID
	if project.Record.Kind == hierarchyrecord.ProjectKindBacking {
		ownerKind = core.ZoneOwnerBackingProject
		ownerID = project.Record.ID
	}
	record, err := zonerecord.NewRecord(environment.Record.ID, core.Zone{
		ID: allocator.Named(ids.KindNetwork, "zone/create"), Name: input.Name, Subnet: input.Subnet,
		Internal: input.Internal, OwnerKind: ownerKind, OwnerID: ownerID,
		AllowGPDNS: input.AllowGPDNS,
	})
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	candidate, err := buildZoneCreationProjection(
		projection.Record, project.Record, record, claim.RevisionID, claim.RenderGeneration,
	)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	projectionEvidence, err := desiredrevision.PreflightProjection(candidate)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	desiredInput, err := desiredrevision.DeriveCurrentMutationDesiredInput(
		ctx, service.repository, environment.Record.ID, previousRevisionID,
		candidate, environment.Record.NetworkPool,
		func(*core.BlueprintDesiredInput) error { return nil },
	)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	if _, err := service.repository.StageEnvironmentBlueprintRevision(ctx, blueprints.EnvironmentBlueprintStageRequest{
		Claim: claim, Guards: guards,
		Mutation: &blueprints.EnvironmentDesiredMutationAudit{Zone: &blueprints.EnvironmentZoneMutationAudit{
			Action: blueprints.EnvironmentZoneMutationCreate, BaseRevisionID: previousRevisionID,
			ZoneID: record.Desired.ID,
			Request: &blueprints.EnvironmentZoneMutationRequest{
				EnvironmentID: input.EnvironmentID, Name: input.Name, Subnet: input.Subnet, Internal: input.Internal,
				AllowGPDNS: input.AllowGPDNS,
			},
		}},
		DesiredInput: desiredInput, DependencyDigest: projectionEvidence.DependencyDigest,
	}); err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	responseBody, err := json.Marshal(apiTypes.Zone{
		ID: record.Desired.ID, EnvironmentID: record.EnvironmentID, Name: record.Desired.Name,
		Subnet: record.Desired.Subnet, Internal: record.Desired.Internal,
		AllowGPDNS: record.Desired.AllowGPDNS,
		OwnerKind:  apiTypes.ZoneOwnerKind(record.Desired.OwnerKind), OwnerID: record.Desired.OwnerID,
	})
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(responseBody)
	response := idempotencyrecord.IdempotencyResponse{
		Status: http.StatusCreated, ContentKind: "application/json",
		Body: append([]byte(nil), responseBody...),
	}
	marker, err := idempotencyrecord.NewCompletedDirectIdempotencyMarker(
		locator,
		evidence.durable,
		response,
		claim.CreatedAt,
	)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	result, createErr := service.repository.PublishEnvironmentZoneDesiredRevisionDirect(
		ctx,
		etcd.EnvironmentZoneDesiredPublication{
			Project: project, Environment: environment, ExpectedHeadRevision: expectedHeadRevision,
			Claim: claim,
			Revision: blueprints.EnvironmentDesiredRevisionIdentity{
				EnvironmentID: environment.Record.ID, RevisionID: claim.RevisionID,
			},
			Projection: candidate, Zone: record, Marker: marker, Guards: guards,
		},
	)
	if createErr != nil {
		if !isUnknownZoneCreationOutcome(createErr) {
			return idempotencyrecord.IdempotencyResponse{}, createErr
		}
		resolution, err = service.idempotency.ResolveUnknown(ctx, locator, evidence, createErr)
	} else {
		resolution, err = service.idempotency.ResolveKnown(ctx, evidence, result)
	}
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	switch resolution.Kind {
	case requestidempotency.ResolutionApplied:
		return cloneIdempotencyResponse(response), nil
	case requestidempotency.ResolutionReplay:
		return cloneIdempotencyResponse(resolution.Response), nil
	default:
		return idempotencyrecord.IdempotencyResponse{}, errs.New(
			errs.KindInternal,
			"Zone creation resolution is invalid",
		)
	}
}

func validateZoneCreationInput(input apiTypes.ZoneCreate) error {
	if err := zonedns.Validate(input.Internal, input.AllowGPDNS); err != nil {
		return err
	}
	if ids.Validate(ids.KindEnvironment, input.EnvironmentID) != nil {
		return errs.New(errs.KindValidationFailed, "Zone creation requires a stable Environment id")
	}
	if err := composekey.Validate(input.Name); err != nil {
		return err
	}
	subnet, err := ipam.ParseIPv4Prefix(input.Subnet)
	if err != nil || subnet.String() != input.Subnet {
		return errs.New(errs.KindValidationFailed, "Zone subnet must be a canonical IPv4 CIDR")
	}
	if input.AllowGPDNS {
		if _, err := zonedns.Gateway(input.Subnet); err != nil {
			return err
		}
	}
	return ipam.ValidateBridgeSubnet(subnet)
}

func isUnknownZoneCreationOutcome(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	kind, ok := errs.KindOf(err)
	return ok && kind == errs.KindStorageUnavailable
}
