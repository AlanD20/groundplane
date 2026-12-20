package backingservices

import (
	"context"
	"net/http"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresAdoptionApplyRequest struct {
	ProjectID string              `json:"project_id"`
	Approval  workexecution.Input `json:"approval"`
	After     []string            `json:"after,omitempty"`
}

type ManagedPostgresAdoptionReview struct {
	Approval       workexecution.Input
	ExpiresAt      time.Time
	StableAlias    string
	ConsumerCount  int
	UpstreamSubnet string
	ProxyImage     string
	ApplyAvailable bool
}

type ManagedPostgresAdoptionPlacementResolver func(context.Context, ManagedPostgresAdoptionSource) (ManagedPostgresAdoptionPlacement, error)

type managedPostgresAdoptionAcceptanceReader interface {
	ReadBackingBackupTaskAcceptance(context.Context, string) (etcd.BackupTaskAcceptance, error)
}

type ManagedPostgresAdoptionService struct {
	reviews    *ManagedPostgresAdoptionReviewer
	placement  ManagedPostgresAdoptionPlacementResolver
	repository managedPostgresAdoptionAcceptanceReader
	backings   *backingrecords.Repository
	queue      *workqueue.Repository
	accepted   *acceptedaction.Submitter
	volumeRoot string
}

func NewManagedPostgresAdoptionService(
	reviews *ManagedPostgresAdoptionReviewer,
	placement ManagedPostgresAdoptionPlacementResolver,
	repository managedPostgresAdoptionAcceptanceReader,
	backings *backingrecords.Repository,
	queue *workqueue.Repository,
	accepted *acceptedaction.Submitter,
	volumeRoot string,
) (*ManagedPostgresAdoptionService, error) {
	if reviews == nil || placement == nil || repository == nil || backings == nil || queue == nil || accepted == nil ||
		environmentpath.ValidateRoot(volumeRoot) != nil || volumeRoot != reviews.volumeRoot {
		return nil, errs.New(errs.KindInternal, "Managed PostgreSQL adoption dependencies are incomplete")
	}
	return &ManagedPostgresAdoptionService{
		reviews:    reviews,
		placement:  placement,
		repository: repository,
		backings:   backings,
		queue:      queue,
		accepted:   accepted,
		volumeRoot: volumeRoot,
	}, nil
}

// Review captures the exact Direct predecessor and placement once, including
// the Agent's fresh observation. Apply reopens this approval by ID and hash.
func (service *ManagedPostgresAdoptionService) Review(
	ctx context.Context,
	projectID string,
) (ManagedPostgresAdoptionReview, error) {
	var zero ManagedPostgresAdoptionReview
	if service == nil || keyvalue.ValidateContext(ctx) != nil || ids.Validate(ids.KindProject, projectID) != nil {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	source, err := service.reviews.Review(ctx, projectID, ids.New(ids.KindPlan), 0)
	if err != nil {
		return zero, err
	}
	defer clear(source.PriorRuntimeBytes)
	defer clear(source.Applied.GetCanonicalYaml())
	placement, err := service.placement(ctx, source)
	if err != nil {
		return zero, err
	}
	planned, err := CompileManagedPostgresAdoption(source, placement, service.volumeRoot)
	if err != nil {
		return zero, err
	}
	defer clear(planned.Encoded)
	defer clear(planned.Plan.PriorBytes)
	artifacts, err := CompileManagedPostgresAdoptionArtifacts(
		planned.Encoded,
		planned.Reference,
		source.Applied,
		service.volumeRoot,
	)
	if err != nil {
		return zero, err
	}
	defer clear(artifacts.Primary.CanonicalYaml)
	defer clear(artifacts.Proxy.CanonicalYaml)
	consumers, err := managedPostgresAdoptionConsumerScopes(source.Consumers)
	if err != nil {
		return zero, err
	}
	capture := backingrecords.ManagedPostgresAdoptionReviewCapture{Approval: planned.Reference, Plan: planned.Encoded,
		Conditions: planned.Conditions, Consumers: consumers, Artifacts: artifacts.Witness}
	change, err := service.backings.PrepareManagedPostgresAdoptionReview(
		ctx,
		projectID,
		service.volumeRoot,
		capture,
		time.Now().UTC(),
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := service.queue.Commit(ctx, change)
	if err != nil {
		return zero, err
	}
	if !result.Succeeded {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	return ManagedPostgresAdoptionReview{Approval: planned.Reference,
		ExpiresAt: planned.Plan.Preflight.ObservedAt.Add(
			backingrecords.ManagedPostgresAdoptionReviewLifetime,
		), StableAlias: source.StableAlias,
		ConsumerCount: len(source.Consumers), UpstreamSubnet: planned.Plan.UpstreamSubnet.String(),
		ProxyImage: planned.Plan.ProxyImageReference, ApplyAvailable: true}, nil
}

type acceptedManagedPostgresAdoption struct {
	Request ManagedPostgresAdoptionApplyRequest                 `json:"request"`
	Review  backingrecords.ManagedPostgresAdoptionReviewCapture `json:"review"`
}

func (service *ManagedPostgresAdoptionService) Apply(
	ctx context.Context,
	key string,
	input ManagedPostgresAdoptionApplyRequest,
) (idempotency.IdempotencyResponse, error) {
	var zero idempotency.IdempotencyResponse
	if service == nil || keyvalue.ValidateContext(ctx) != nil ||
		ids.Validate(ids.KindProject, input.ProjectID) != nil ||
		ids.Validate(ids.KindPlan, input.Approval.ID) != nil ||
		input.Approval.Validate() != nil {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	input.After = slices.Clone(input.After)
	locator := idempotency.IdempotencyLocator{
		Method:    http.MethodPost,
		Route:     backingchange.ManagedPostgresAdoptionApplyRoute,
		ScopeKind: idempotency.IdempotencyScopeProject,
		ScopeID:   input.ProjectID,
		Key:       key,
	}
	if err := idempotency.ValidateIdempotencyLocator(locator); err != nil {
		return zero, err
	}
	intent, err := service.accepted.Begin(ctx, requestidempotency.CanonicalIntentV1{
		Method: locator.Method, Route: locator.Route, Scope: requestidempotency.Scope{Kind: requestidempotency.ScopeProject, ID: input.ProjectID},
		Path: []requestidempotency.PathBinding{
			{Name: "project_id", Value: input.ProjectID},
		}, Query: requestidempotency.Object(),
		Body: requestidempotency.JSONBody(requestidempotency.Object(
			requestidempotency.Field{Name: "review_id", Value: requestidempotency.String(input.Approval.ID)},
			requestidempotency.Field{Name: "approval_sha256", Value: requestidempotency.String(input.Approval.SHA256)},
			requestidempotency.Field{Name: "after", Value: acceptedaction.AfterValue(input.After)},
		)),
	}, locator)
	if err != nil {
		return zero, err
	}
	defer intent.Destroy()
	if response, found := intent.Replay(); found {
		return response, nil
	}
	at := time.Now().UTC()
	capture, consume, err := service.backings.ReadManagedPostgresAdoptionReview(
		ctx,
		input.ProjectID,
		service.volumeRoot,
		input.Approval,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer clear(capture.Plan)
	owner, err := service.repository.ReadBackingBackupTaskAcceptance(ctx, input.ProjectID)
	if err != nil {
		return zero, err
	}
	if owner.Owner.ProjectID != input.ProjectID || owner.Owner.TenantID != "" || owner.Owner.EnvironmentID == "" {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	guards, err := keyvalue.MergeExactGuards(capture.Conditions, owner.Guards)
	if err != nil {
		return zero, err
	}
	task := workexecution.Task{
		ID:         ids.New(ids.KindTask),
		Actor:      workexecution.OperatorActor,
		Action:     workexecution.ActionUpdate,
		TargetID:   input.ProjectID,
		TargetName: owner.Name,
		Scope: workexecution.Scope{
			ProjectID:     owner.Owner.ProjectID,
			EnvironmentID: owner.Owner.EnvironmentID,
		},
		After:     input.After,
		CreatedAt: at,
		UpdatedAt: at,
		Deadline:  at.Add(acceptedaction.QueueTimeout),
	}
	submission := intent.Submission(task, ManagedPostgresAdoptionPreparationKind)
	submission.Guards, submission.Publication = guards, consume
	return acceptedaction.Submit(
		ctx,
		service.accepted,
		submission,
		acceptedManagedPostgresAdoption{Request: input, Review: capture},
	)
}

func (service *ManagedPostgresAdoptionService) AcceptedPreparations() []taskdependencies.Registration {
	if service == nil {
		return nil
	}
	return []taskdependencies.Registration{
		acceptedaction.Registration(service.accepted, ManagedPostgresAdoptionPreparationKind,
			workexecution.ActionUpdate, ids.KindProject, service.prepareAccepted),
	}
}

func (service *ManagedPostgresAdoptionService) prepareAccepted(
	ctx context.Context,
	snapshot workqueue.TaskSnapshot,
	revision int64,
	at time.Time,
	input acceptedManagedPostgresAdoption,
) (taskdependencies.Prepared, error) {
	var zero taskdependencies.Prepared
	task, request, capture := snapshot.Task, input.Request, input.Review
	defer clear(capture.Plan)
	if task.Scope.ProjectID != request.ProjectID || task.TargetID != request.ProjectID ||
		!slices.Equal(task.After, request.After) ||
		request.Approval != capture.Approval {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	plan, err := capture.Open(request.ProjectID, service.volumeRoot, task.CreatedAt)
	if err != nil {
		return zero, err
	}
	defer clear(plan.PriorBytes)
	if err := keyvalue.CheckExactConditions(ctx, service.reviews.store, capture.Conditions, revision); err != nil {
		return zero, err
	}
	owner, err := service.backings.ReadBackupOwner(ctx, task.TargetID, revision)
	if err != nil {
		return zero, err
	}
	if err := service.verifyManagedPostgresAdoptionArtifacts(ctx, plan, capture, owner); err != nil {
		return zero, err
	}
	intent, err := capture.Artifacts.Reference(capture.Approval)
	if err != nil {
		return zero, err
	}
	promoted, item, err := compileManagedPostgresAdoptionWork(
		snapshot,
		intent,
		at,
		owner,
		plan.Preflight.Actor.HostID,
		capture.Consumers,
	)
	if err != nil {
		return zero, err
	}
	authority, err := prepareManagedPostgresAdoptionAuthority(
		ctx,
		service.backings,
		snapshot,
		promoted,
		item,
		capture,
		service.volumeRoot,
	)
	if err != nil {
		return zero, err
	}
	return taskdependencies.Prepared{Task: promoted, Graph: []workexecution.Item{item}, Authority: authority}, nil
}

func (service *ManagedPostgresAdoptionService) verifyManagedPostgresAdoptionArtifacts(
	ctx context.Context,
	plan executionplan.ManagedPostgresAdoptionPlan,
	capture backingrecords.ManagedPostgresAdoptionReviewCapture,
	owner backingrecords.BackupOwner,
) error {
	prior, err := executionplan.OpenPostgresRecoveryCatalogTarget(plan.PriorBytes, plan.Prior, service.volumeRoot)
	if err != nil {
		return err
	}
	serving, found, err := service.reviews.releases.GetPostgresRuntimeAt(
		ctx,
		owner.EnvironmentID,
		owner.ServiceID,
		owner.ReadRevision,
	)
	if err != nil {
		return err
	}
	if !found || serving.ReadRevision != owner.ReadRevision || serving.Revision != prior.Predecessor.ServingRevision {
		return invalidManagedPostgresAdoptionAdmission()
	}
	defer clear(serving.Record.Artifact)
	incumbent, _, err := backingpostgresruntime.Select(serving.Record)
	if err != nil {
		return err
	}
	defer clear(incumbent.CanonicalYaml)
	compiled, err := CompileManagedPostgresAdoptionArtifacts(
		capture.Plan,
		capture.Approval,
		incumbent,
		service.volumeRoot,
	)
	if err != nil {
		return err
	}
	defer clear(compiled.Primary.CanonicalYaml)
	defer clear(compiled.Proxy.CanonicalYaml)
	if compiled.Witness != capture.Artifacts {
		return invalidManagedPostgresAdoptionAdmission()
	}
	return nil
}
