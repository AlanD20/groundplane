package backingservices

import (
	"context"
	"net/http"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	ledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	BackingInstanceRestoreApplyRoute = change.RestoreInstanceRoute
	acceptedInstanceRestoreKind      = workqueue.BackingInstanceRestorePreparationKind
)

type instanceRestoreApplyRepository interface {
	ReadBackingBackupTaskAcceptance(context.Context, string) (etcd.BackupTaskAcceptance, error)
	PrepareBackingInstanceRestoreWork(
		context.Context,
		etcd.BackingInstanceRestoreWorkInput,
	) (etcd.PreparedBackingInstanceRestoreWork, error)
}

// InstanceRestoreApplyReadiness admits a reviewed restore only while its full
// native executor and credential delivery can service the reviewed operation.
// Any durable comparisons returned here join the work publication transaction.
type InstanceRestoreApplyReadiness func(context.Context, PreparedInstanceRestoreReview) ([]keyvalue.Condition, error)

// InstanceRestoreApplyRequest accepts the reviewed current-era restore. An
// operator-supplied old-era identity requires explicit transient delivery and
// is outside this input. No secret is ever part of an accepted request.
type InstanceRestoreApplyRequest = change.RestoreInstanceApplyRequest

type InstanceRestoreApplyService struct {
	reviews     *InstanceRestoreReviewService
	repository  instanceRestoreApplyRepository
	accepted    *acceptedaction.Submitter
	replay      requestidempotency.EvidenceRepository
	coordinator *requestidempotency.Coordinator
	readiness   InstanceRestoreApplyReadiness
}

func NewInstanceRestoreApplyService(reviews *InstanceRestoreReviewService, repository instanceRestoreApplyRepository,
	accepted *acceptedaction.Submitter, replay requestidempotency.EvidenceRepository,
	coordinator *requestidempotency.Coordinator, readiness InstanceRestoreApplyReadiness,
) (*InstanceRestoreApplyService, error) {
	if reviews == nil || repository == nil || accepted == nil || replay == nil || coordinator == nil ||
		readiness == nil {
		return nil, errs.New(errs.KindInternal, "Backing Service restore Apply dependencies are incomplete")
	}
	return &InstanceRestoreApplyService{reviews: reviews, repository: repository, accepted: accepted,
		replay: replay, coordinator: coordinator, readiness: readiness}, nil
}

func (service *InstanceRestoreApplyService) Apply(
	ctx context.Context,
	key string,
	input InstanceRestoreApplyRequest,
) (idempotency.IdempotencyResponse, error) {
	var zero idempotency.IdempotencyResponse
	if service == nil || service.accepted == nil || ctx == nil {
		return zero, errs.New(errs.KindInternal, "Backing Service restore Apply is unavailable")
	}
	if ids.Validate(ids.KindProject, input.BackingProjectID) != nil ||
		ids.Validate(ids.KindRecoveryPoint, input.RecoveryPointID) != nil ||
		input.Approval.Validate() != nil {
		return zero, errs.New(
			errs.KindValidationFailed,
			"Backing Service restore Apply requires an exact project, recovery point and approval",
		)
	}
	input.After = slices.Clone(input.After)
	if input.Settings != nil {
		settings := clonePostgresRuntimeChangeSettings(*input.Settings)
		input.Settings = &settings
	}
	locator := idempotency.IdempotencyLocator{Method: http.MethodPost, Route: BackingInstanceRestoreApplyRoute,
		ScopeKind: idempotency.IdempotencyScopeProject, ScopeID: input.BackingProjectID, Key: key}
	if err := idempotency.ValidateIdempotencyLocator(locator); err != nil {
		return zero, err
	}
	version, digest, err := canonicalInstanceRestoreApply(ctx, input)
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
	approved, readinessGuards, err := service.confirmApply(ctx, input)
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
		return zero, invalidInstanceRestoreReview()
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
	guards, err := keyvalue.MergeExactGuards(approved.Conditions, owner.Guards)
	if err != nil {
		return zero, err
	}
	if approved.Plan.Mode == change.Managed {
		guards, err = ledger.JoinPostgresCredentialReadConditions(guards, readinessGuards)
	} else {
		guards, err = keyvalue.MergeExactGuards(guards, readinessGuards)
	}
	if err != nil {
		return zero, err
	}
	submission := acceptedaction.Submission{Task: task, Kind: acceptedInstanceRestoreKind,
		Locator: locator, Intent: intent, Evidence: evidence, Guards: guards}
	format := backupobject.SourceFormat(approved.Summary.RecoveryFormat)
	if approved.Plan.Mode == change.Direct && format == backupobject.SourceFormatPostgresInstance {
		return acceptedaction.SubmitDirectPostgresRestore(
			ctx,
			service.accepted,
			submission,
			input,
			approved.Plan,
			format,
		)
	}
	return acceptedaction.Submit(ctx, service.accepted, submission, input)
}

func canonicalInstanceRestoreApply(
	ctx context.Context,
	input InstanceRestoreApplyRequest,
) (requestidempotency.Version, *requestidempotency.Digest, error) {
	fields := []requestidempotency.Field{
		{Name: "recovery_point_id", Value: requestidempotency.String(input.RecoveryPointID)},
		{Name: "review_id", Value: requestidempotency.String(input.Approval.ID)},
		{Name: "approval_sha256", Value: requestidempotency.String(input.Approval.SHA256)},
		{Name: "after", Value: acceptedaction.AfterValue(input.After)},
	}
	if input.Settings != nil {
		settings, err := postgresRuntimeChangeIntentFields(*input.Settings)
		if err != nil {
			return 0, nil, err
		}
		fields = append(
			fields,
			requestidempotency.Field{Name: "settings", Value: requestidempotency.Object(settings...)},
		)
	}
	return requestidempotency.Canonicalize(ctx, requestidempotency.CanonicalIntentV1{
		Method: http.MethodPost, Route: BackingInstanceRestoreApplyRoute,
		Scope: requestidempotency.Scope{Kind: requestidempotency.ScopeProject, ID: input.BackingProjectID},
		Path: []requestidempotency.PathBinding{
			{Name: "project_id", Value: input.BackingProjectID},
		}, Query: requestidempotency.Object(),
		Body: requestidempotency.JSONBody(requestidempotency.Object(fields...)),
	})
}

func (service *InstanceRestoreApplyService) confirmApply(ctx context.Context, input InstanceRestoreApplyRequest) (
	PreparedInstanceRestoreReview, []keyvalue.Condition, error,
) {
	approved, err := service.reviews.Confirm(ctx, InstanceRestoreReviewRequest{BackingProjectID: input.BackingProjectID,
		RecoveryPointID: input.RecoveryPointID, ReviewID: input.Approval.ID, Settings: input.Settings}, input.Approval)
	if err != nil {
		return PreparedInstanceRestoreReview{}, nil, err
	}
	guards, err := service.readiness(ctx, approved)
	if err != nil {
		approved.ClearRuntimeInputs()
		return PreparedInstanceRestoreReview{}, nil, err
	}
	return approved, guards, nil
}

func (service *InstanceRestoreApplyService) AcceptedPreparations() []taskdependencies.Registration {
	return []taskdependencies.Registration{acceptedaction.Registration(service.accepted, acceptedInstanceRestoreKind,
		workexecution.ActionRestore, ids.KindProject, service.prepareAcceptedRestore)}
}

func (service *InstanceRestoreApplyService) prepareAcceptedRestore(ctx context.Context, snapshot workqueue.TaskSnapshot,
	_ int64, at time.Time, input InstanceRestoreApplyRequest,
) (taskdependencies.Prepared, error) {
	var zero taskdependencies.Prepared
	task := snapshot.Task
	if task.Actor != workexecution.OperatorActor || task.Action != workexecution.ActionRestore ||
		task.Scope.TenantID != "" ||
		task.Scope.ProjectID != input.BackingProjectID ||
		task.TargetID != input.BackingProjectID ||
		!slices.Equal(task.After, input.After) {
		return zero, invalidInstanceRestoreReview()
	}
	approved, readinessGuards, err := service.confirmApply(ctx, input)
	if err != nil {
		return zero, err
	}
	defer approved.ClearRuntimeInputs()
	if task.Scope.EnvironmentID != approved.Plan.Environment {
		return zero, invalidInstanceRestoreReview()
	}
	work := etcd.BackingInstanceRestoreWorkInput{
		Accepted: snapshot, Plan: approved.Plan, Approval: approved.Approval, Runtime: approved.Runtime,
		PriorRuntime: approved.PriorRuntime, PriorAbsence: approved.PriorAbsence, PreparedAt: at,
	}
	if approved.ManagedPreparation != nil {
		// The operator approved both references. Native execution uses the Plan
		// digest and persists the reviewed endpoint authority beside it.
		work.Approval = approved.ManagedPlanApproval
		work.ManagedPreparation = approved.ManagedPreparation
		work.ManagedEndpointApproval = approved.ManagedPreparation.AuthorityInput
	}
	native, err := service.repository.PrepareBackingInstanceRestoreWork(ctx, work)
	if err != nil {
		return zero, err
	}
	authority, err := workqueue.JoinChanges(native.Authority, workqueue.Change{Conditions: approved.Conditions},
		workqueue.Change{Conditions: readinessGuards})
	if err != nil {
		keyvalue.ClearMutationValues(native.Authority.Mutations)
		return zero, err
	}
	return taskdependencies.Prepared{Task: native.Task, Graph: []workexecution.Item{native.Item}, Authority: authority,
		DirectPostgresRestore: native.DirectPostgresRestore}, nil
}
