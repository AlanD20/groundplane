package backingservices

import (
	"context"
	"net/http"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const databaseReplacementKind = workqueue.BackingDatabaseReplacementPreparationKind

type DatabaseReplacementApplyRequest = change.DatabaseReplacementApplyRequest

// DatabaseReplacementApplyReadiness must establish support for this
// operation's logical import, transfer and publication on the reviewed host.
type DatabaseReplacementApplyReadiness func(context.Context, PreparedDatabaseReplacementReview) ([]keyvalue.Condition, error)

type databaseReplacementApplyRepository interface {
	ReadBackingBackupTaskAcceptance(context.Context, string) (etcd.BackupTaskAcceptance, error)
	PrepareBackingDatabaseReplacementWork(
		context.Context,
		etcd.BackingDatabaseReplacementWorkInput,
	) (etcd.PreparedBackingInstanceRestoreWork, error)
}

type DatabaseReplacementApplyService struct {
	reviews     *DatabaseReplacementReviewService
	repository  databaseReplacementApplyRepository
	accepted    *acceptedaction.Submitter
	replay      requestidempotency.EvidenceRepository
	coordinator *requestidempotency.Coordinator
	readiness   DatabaseReplacementApplyReadiness
}

func NewDatabaseReplacementApplyService(
	reviews *DatabaseReplacementReviewService,
	repository databaseReplacementApplyRepository,
	accepted *acceptedaction.Submitter,
	replay requestidempotency.EvidenceRepository,
	coordinator *requestidempotency.Coordinator,
	readiness DatabaseReplacementApplyReadiness,
) (*DatabaseReplacementApplyService, error) {
	if reviews == nil || repository == nil || accepted == nil || replay == nil || coordinator == nil ||
		readiness == nil {
		return nil, errs.New(
			errs.KindInternal,
			"Backing Service database replacement Apply dependencies are incomplete",
		)
	}
	return &DatabaseReplacementApplyService{reviews: reviews, repository: repository, accepted: accepted,
		replay: replay, coordinator: coordinator, readiness: readiness}, nil
}

func (service *DatabaseReplacementApplyService) Apply(
	ctx context.Context,
	key string,
	input DatabaseReplacementApplyRequest,
) (
	idempotency.IdempotencyResponse, error,
) {
	var zero idempotency.IdempotencyResponse
	if service == nil || service.accepted == nil || ctx == nil {
		return zero, errs.New(errs.KindInternal, "Backing Service database replacement Apply is unavailable")
	}
	if ids.Validate(ids.KindProject, input.BackingProjectID) != nil ||
		ids.Validate(ids.KindEnvironment, input.SourceEnvironmentID) != nil ||
		ids.Validate(ids.KindBackupSource, input.SourceID) != nil ||
		ids.Validate(ids.KindRecoveryPoint, input.RecoveryPointID) != nil ||
		input.Plan.Validate() != nil ||
		input.Exclusions.Validate() != nil {
		return zero, errs.New(
			errs.KindValidationFailed,
			"database replacement requires the exact source, plan and exclusions",
		)
	}
	input.After = slices.Clone(input.After)
	locator := idempotency.IdempotencyLocator{Method: http.MethodPost, Route: change.DatabaseReplacementApplyRoute,
		ScopeKind: idempotency.IdempotencyScopeProject, ScopeID: input.BackingProjectID, Key: key}
	if err := idempotency.ValidateIdempotencyLocator(locator); err != nil {
		return zero, err
	}
	version, digest, err := canonicalDatabaseReplacementApply(ctx, input)
	if err != nil {
		return zero, err
	}
	defer digest.Destroy()
	evidence, err := service.coordinator.ProtectIntent(ctx, version, digest)
	if err != nil {
		return zero, err
	}
	defer evidence.Destroy()
	resolved, existing, err := service.coordinator.ResolveExisting(ctx, service.replay, locator, evidence)
	if err != nil || existing {
		return resolved.Response, err
	}
	approved, _, err := service.confirmDatabaseReplacement(ctx, input)
	if err != nil {
		return zero, err
	}
	defer approved.ClearRuntimeInputs()
	owner, err := service.repository.ReadBackingBackupTaskAcceptance(ctx, input.BackingProjectID)
	if err != nil {
		return zero, err
	}
	scope := workexecution.Scope{ProjectID: approved.Plan.BackingProject, EnvironmentID: approved.Plan.Environment}
	if owner.Owner.ProjectID != scope.ProjectID || owner.Owner.EnvironmentID != scope.EnvironmentID ||
		owner.Owner.TenantID != "" {
		return zero, invalidDatabaseReplacementReview()
	}
	intent, err := evidence.DurableRecord()
	if err != nil {
		return zero, err
	}
	defer clear(intent.Ciphertext)
	at := time.Now().UTC()
	task := workexecution.Task{
		ID:         ids.New(ids.KindTask),
		Actor:      workexecution.OperatorActor,
		Action:     workexecution.ActionRestore,
		TargetID:   input.BackingProjectID,
		TargetName: owner.Name,
		Scope:      scope,
		After:      input.After,
		CreatedAt:  at,
		UpdatedAt:  at,
		Deadline:   at.Add(acceptedaction.QueueTimeout),
	}
	// This queues the protected intent. The complete review guards must join
	// native publication after prerequisites, when all claims can be acquired.
	return acceptedaction.Submit(
		ctx,
		service.accepted,
		acceptedaction.Submission{Task: task, Kind: databaseReplacementKind,
			Locator: locator, Intent: intent, Evidence: evidence, Guards: owner.Guards},
		input,
	)
}

func canonicalDatabaseReplacementApply(ctx context.Context, input DatabaseReplacementApplyRequest) (
	requestidempotency.Version, *requestidempotency.Digest, error,
) {
	return requestidempotency.Canonicalize(ctx, requestidempotency.CanonicalIntentV1{
		Method: http.MethodPost, Route: change.DatabaseReplacementApplyRoute,
		Scope: requestidempotency.Scope{Kind: requestidempotency.ScopeProject, ID: input.BackingProjectID},
		Path: []requestidempotency.PathBinding{
			{Name: "project_id", Value: input.BackingProjectID},
		}, Query: requestidempotency.Object(),
		Body: requestidempotency.JSONBody(requestidempotency.Object(
			requestidempotency.Field{
				Name:  "source_environment_id",
				Value: requestidempotency.String(input.SourceEnvironmentID),
			},
			requestidempotency.Field{Name: "source_id", Value: requestidempotency.String(input.SourceID)},
			requestidempotency.Field{
				Name:  "recovery_point_id",
				Value: requestidempotency.String(input.RecoveryPointID),
			},
			requestidempotency.Field{Name: "review_id", Value: requestidempotency.String(input.Plan.ID)},
			requestidempotency.Field{Name: "approval_sha256", Value: requestidempotency.String(input.Plan.SHA256)},
			requestidempotency.Field{Name: "exclusions_id", Value: requestidempotency.String(input.Exclusions.ID)},
			requestidempotency.Field{
				Name:  "exclusions_sha256",
				Value: requestidempotency.String(input.Exclusions.SHA256),
			},
			requestidempotency.Field{Name: "after", Value: acceptedaction.AfterValue(input.After)},
		)),
	})
}

func (service *DatabaseReplacementApplyService) confirmDatabaseReplacement(
	ctx context.Context,
	input DatabaseReplacementApplyRequest,
) (
	PreparedDatabaseReplacementReview, []keyvalue.Condition, error,
) {
	approved, err := service.reviews.Confirm(ctx, DatabaseReplacementReviewRequest{
		BackingProjectID: input.BackingProjectID, SourceEnvironmentID: input.SourceEnvironmentID, SourceID: input.SourceID,
		RecoveryPointID: input.RecoveryPointID, ReviewID: input.Plan.ID,
	}, DatabaseReplacementApproval{Plan: input.Plan, Exclusions: input.Exclusions})
	if err != nil {
		return PreparedDatabaseReplacementReview{}, nil, err
	}
	guards, err := service.readiness(ctx, approved)
	if err != nil {
		approved.ClearRuntimeInputs()
		return PreparedDatabaseReplacementReview{}, nil, err
	}
	if len(guards) == 0 {
		approved.ClearRuntimeInputs()
		return PreparedDatabaseReplacementReview{}, nil, errs.New(errs.KindAgentReadinessChanged,
			"database replacement requires its reviewed Agent capability and publication authority")
	}
	return approved, guards, nil
}

func (service *DatabaseReplacementApplyService) AcceptedPreparations() []taskdependencies.Registration {
	return []taskdependencies.Registration{acceptedaction.Registration(service.accepted, databaseReplacementKind,
		workexecution.ActionRestore, ids.KindProject, service.prepareAcceptedDatabaseReplacement)}
}

func (service *DatabaseReplacementApplyService) prepareAcceptedDatabaseReplacement(
	ctx context.Context,
	snapshot workqueue.TaskSnapshot,
	_ int64,
	at time.Time,
	input DatabaseReplacementApplyRequest,
) (taskdependencies.Prepared, error) {
	var zero taskdependencies.Prepared
	task := snapshot.Task
	if task.Actor != workexecution.OperatorActor || task.Action != workexecution.ActionRestore ||
		task.Scope.TenantID != "" ||
		task.Scope.ProjectID != input.BackingProjectID ||
		task.TargetID != input.BackingProjectID ||
		!slices.Equal(task.After, input.After) {
		return zero, invalidDatabaseReplacementReview()
	}
	approved, readinessGuards, err := service.confirmDatabaseReplacement(ctx, input)
	if err != nil {
		return zero, err
	}
	defer approved.ClearRuntimeInputs()
	if task.Scope.EnvironmentID != approved.Plan.Environment {
		return zero, invalidDatabaseReplacementReview()
	}
	inputWork := etcd.BackingDatabaseReplacementWorkInput{
		Accepted: snapshot, Plan: approved.Plan, Approval: approved.Approval.Plan, Exclusions: approved.Approval.Exclusions,
		Selection: approved.Selection, Runtime: approved.Runtime, PriorRuntime: approved.PriorRuntime, PreparedAt: at,
	}
	if approved.ManagedPreparation != nil {
		inputWork.Approval = approved.ManagedPlanApproval
		inputWork.ManagedPreparation = approved.ManagedPreparation
	}
	native, err := service.repository.PrepareBackingDatabaseReplacementWork(ctx, inputWork)
	if err != nil {
		return zero, err
	}
	authority, err := workqueue.JoinChanges(native.Authority, workqueue.Change{Conditions: approved.Conditions},
		workqueue.Change{Conditions: readinessGuards})
	if err != nil {
		keyvalue.ClearMutationValues(native.Authority.Mutations)
		return zero, err
	}
	return taskdependencies.Prepared{
		Task:      native.Task,
		Graph:     []workexecution.Item{native.Item},
		Authority: authority,
	}, nil
}
