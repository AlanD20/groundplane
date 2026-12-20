package backingservices

import (
	"context"
	"math"
	"net/http"
	"slices"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresRuntimeChangeApplyRequest struct {
	BackingProjectID string                        `json:"backing_project_id"`
	Approval         workexecution.Input           `json:"approval"`
	Maintenance      bool                          `json:"maintenance"`
	Settings         PostgresRuntimeChangeSettings `json:"settings"`
	After            []string                      `json:"after,omitempty"`
}

type postgresRuntimeChangeApplyRepository interface {
	ReadBackingBackupTaskAcceptance(context.Context, string) (etcd.BackupTaskAcceptance, error)
	PreparePostgresRuntimeChangeWork(
		context.Context,
		etcd.PostgresRuntimeChangeWorkInput,
	) (etcd.PreparedPostgresRuntimeChangeWork, error)
}

type postgresRuntimeChangeReviewReader interface {
	Review(context.Context, PostgresRuntimeChangeReviewRequest) (PreparedPostgresRuntimeChangeReview, error)
}

type PostgresRuntimeChangeService struct {
	reviews     postgresRuntimeChangeReviewReader
	repository  postgresRuntimeChangeApplyRepository
	accepted    *acceptedaction.Submitter
	replay      requestidempotency.EvidenceRepository
	coordinator *requestidempotency.Coordinator
	settings    *PostgresRuntimeChangeReviewService
	writer      *etcd.IdempotencyRepository
}

func NewPostgresRuntimeChangeService(
	reviews *PostgresRuntimeChangeReviewService,
	writer *etcd.IdempotencyRepository,
	repository postgresRuntimeChangeApplyRepository,
	accepted *acceptedaction.Submitter,
	replay requestidempotency.EvidenceRepository,
	coordinator *requestidempotency.Coordinator,
) (*PostgresRuntimeChangeService, error) {
	if reviews == nil || writer == nil || repository == nil || accepted == nil || replay == nil || coordinator == nil {
		return nil, errs.New(errs.KindInternal, "PostgreSQL runtime change Apply dependencies are incomplete")
	}
	return &PostgresRuntimeChangeService{
		reviews: reviews, settings: reviews, writer: writer,
		repository:  repository,
		accepted:    accepted,
		replay:      replay,
		coordinator: coordinator,
	}, nil
}

func (service *PostgresRuntimeChangeService) Review(ctx context.Context, input PostgresRuntimeChangeReviewRequest,
) (PostgresRuntimeChangeReviewSummary, error) {
	review, err := service.reviews.Review(ctx, input)
	if err != nil {
		return PostgresRuntimeChangeReviewSummary{}, err
	}
	defer review.ClearRuntimeInputs()
	return review.Summary, nil
}

func (service *PostgresRuntimeChangeService) Apply(
	ctx context.Context,
	key string,
	input PostgresRuntimeChangeApplyRequest,
) (idempotency.IdempotencyResponse, error) {
	var zero idempotency.IdempotencyResponse
	if ctx == nil || service == nil || service.accepted == nil {
		return zero, errs.New(errs.KindInternal, "PostgreSQL runtime change Apply is unavailable")
	}
	if ids.Validate(ids.KindProject, input.BackingProjectID) != nil ||
		ids.Validate(ids.KindPlan, input.Approval.ID) != nil ||
		input.Approval.Validate() != nil {
		return zero, errs.New(
			errs.KindValidationFailed,
			"PostgreSQL runtime change Apply requires an exact Backing Service and review",
		)
	}
	input.After = slices.Clone(input.After)
	input.Settings = clonePostgresRuntimeChangeSettings(input.Settings)
	if input.Settings.Command != nil && *input.Settings.Command == nil {
		command := []string{}
		input.Settings.Command = &command
	}
	locator := idempotency.IdempotencyLocator{Method: http.MethodPost, Route: change.PostgresRuntimeChangeApplyRoute,
		ScopeKind: idempotency.IdempotencyScopeProject, ScopeID: input.BackingProjectID, Key: key}
	if err := idempotency.ValidateIdempotencyLocator(locator); err != nil {
		return zero, err
	}
	version, digest, err := canonicalPostgresRuntimeChangeApply(ctx, input)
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
	review, err := service.confirmApply(ctx, input)
	if err != nil {
		return zero, err
	}
	defer review.ClearRuntimeInputs()
	owner, err := service.repository.ReadBackingBackupTaskAcceptance(ctx, input.BackingProjectID)
	if err != nil {
		return zero, err
	}
	plan := review.work.Plan
	scope := workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment}
	if owner.Owner.ProjectID != scope.ProjectID || owner.Owner.EnvironmentID != scope.EnvironmentID ||
		owner.Owner.TenantID != "" {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	guards, err := native.JoinPostgresCredentialReadConditions(review.work.ReviewGuards, owner.Guards)
	if err != nil {
		return zero, err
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
		Action:     workexecution.ActionUpdate,
		TargetID:   input.BackingProjectID,
		TargetName: owner.Name,
		Scope:      scope,
		After:      input.After,
		CreatedAt:  at,
		UpdatedAt:  at,
		Deadline:   at.Add(acceptedaction.QueueTimeout),
	}
	return acceptedaction.Submit(
		ctx,
		service.accepted,
		acceptedaction.Submission{Task: task, Kind: workqueue.BackingPostgresRuntimeChangePreparationKind,
			Locator: locator, Intent: intent, Evidence: evidence, Guards: guards},
		input,
	)
}

func (service *PostgresRuntimeChangeService) confirmApply(ctx context.Context, input PostgresRuntimeChangeApplyRequest,
) (PreparedPostgresRuntimeChangeReview, error) {
	review, err := service.reviews.Review(ctx, PostgresRuntimeChangeReviewRequest{
		ProjectID: input.BackingProjectID, ReviewID: input.Approval.ID, Maintenance: input.Maintenance, Settings: input.Settings,
	})
	if err != nil {
		return PreparedPostgresRuntimeChangeReview{}, err
	}
	if review.approval != input.Approval || review.work.Plan.BackingProject != input.BackingProjectID ||
		review.work.Plan.Maintenance != input.Maintenance {
		review.ClearRuntimeInputs()
		return PreparedPostgresRuntimeChangeReview{}, invalidPostgresRuntimeChangeReview()
	}
	if !review.ready {
		review.ClearRuntimeInputs()
		return PreparedPostgresRuntimeChangeReview{}, errs.New(errs.KindRequestUnavailable,
			"The selected Agent is not ready for PostgreSQL runtime changes")
	}
	return review, nil
}

func (service *PostgresRuntimeChangeService) AcceptedPreparations() []taskdependencies.Registration {
	return []taskdependencies.Registration{
		acceptedaction.Registration(service.accepted, workqueue.BackingPostgresRuntimeChangePreparationKind,
			workexecution.ActionUpdate, ids.KindProject, service.prepareAccepted),
	}
}

func (service *PostgresRuntimeChangeService) prepareAccepted(ctx context.Context, snapshot workqueue.TaskSnapshot,
	_ int64, at time.Time, input PostgresRuntimeChangeApplyRequest,
) (taskdependencies.Prepared, error) {
	var zero taskdependencies.Prepared
	task := snapshot.Task
	if task.Actor != workexecution.OperatorActor || task.Action != workexecution.ActionUpdate ||
		task.Scope.TenantID != "" ||
		task.Scope.ProjectID != input.BackingProjectID ||
		task.TargetID != input.BackingProjectID ||
		!slices.Equal(task.After, input.After) {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	review, err := service.confirmApply(ctx, input)
	if err != nil {
		return zero, err
	}
	defer review.ClearRuntimeInputs()
	work, err := review.Confirm(input.Approval, snapshot, at)
	if err != nil {
		return zero, err
	}
	defer clear(work.Runtime)
	prepared, err := service.repository.PreparePostgresRuntimeChangeWork(ctx, work)
	if err != nil {
		return zero, err
	}
	return taskdependencies.Prepared{
		Task:      prepared.Task,
		Graph:     []workexecution.Item{prepared.Item},
		Authority: prepared.Authority,
	}, nil
}

func canonicalPostgresRuntimeChangeApply(ctx context.Context, input PostgresRuntimeChangeApplyRequest,
) (requestidempotency.Version, *requestidempotency.Digest, error) {
	fields := []requestidempotency.Field{
		{Name: "review_id", Value: requestidempotency.String(input.Approval.ID)},
		{Name: "approval_sha256", Value: requestidempotency.String(input.Approval.SHA256)},
		{Name: "maintenance", Value: requestidempotency.Bool(input.Maintenance)},
		{Name: "after", Value: acceptedaction.AfterValue(input.After)},
	}
	settings, err := postgresRuntimeChangeIntentFields(input.Settings)
	if err != nil {
		return 0, nil, err
	}
	fields = append(fields, settings...)
	return requestidempotency.Canonicalize(ctx, requestidempotency.CanonicalIntentV1{
		Method: http.MethodPost, Route: change.PostgresRuntimeChangeApplyRoute,
		Scope: requestidempotency.Scope{Kind: requestidempotency.ScopeProject, ID: input.BackingProjectID},
		Path: []requestidempotency.PathBinding{
			{Name: "project_id", Value: input.BackingProjectID},
		}, Query: requestidempotency.Object(),
		Body: requestidempotency.JSONBody(requestidempotency.Object(fields...)),
	})
}

func postgresRuntimeChangeIntentFields(settings PostgresRuntimeChangeSettings) ([]requestidempotency.Field, error) {
	if err := validatePostgresRuntimeChangeInput(settings); err != nil {
		return nil, err
	}
	var fields []requestidempotency.Field
	if settings.Image != nil {
		fields = append(
			fields,
			requestidempotency.Field{Name: "image", Value: requestidempotency.String(*settings.Image)},
		)
	}
	if settings.CPUs != nil {
		cpus := *settings.CPUs
		if !(cpus >= 0 && cpus <= math.MaxFloat32) {
			return nil, errs.New(errs.KindValidationFailed, "PostgreSQL runtime change CPU limit is invalid")
		}
		// The protected intent protocol models whole JSON numbers. Carry the
		// canonical decimal CPU value as text to preserve fractional limits.
		fields = append(
			fields,
			requestidempotency.Field{
				Name:  "cpus",
				Value: requestidempotency.String(strconv.FormatFloat(cpus+0, 'g', -1, 64)),
			},
		)
	}
	if settings.Memory != nil {
		fields = append(
			fields,
			requestidempotency.Field{Name: "memory", Value: requestidempotency.String(*settings.Memory)},
		)
	}
	if settings.Command != nil {
		command := make([]requestidempotency.Value, 0, len(*settings.Command))
		for _, argument := range *settings.Command {
			command = append(command, requestidempotency.String(argument))
		}
		fields = append(fields, requestidempotency.Field{Name: "command", Value: requestidempotency.List(command...)})
	}
	if settings.AdditionalVolumes != nil {
		mounts := make([]requestidempotency.Value, 0, len(*settings.AdditionalVolumes))
		for _, mount := range *settings.AdditionalVolumes {
			mounts = append(mounts, requestidempotency.Object(
				requestidempotency.Field{Name: "volume_id", Value: requestidempotency.String(mount.VolumeID)},
				requestidempotency.Field{Name: "target", Value: requestidempotency.String(mount.Target)},
				requestidempotency.Field{Name: "read_only", Value: requestidempotency.Bool(mount.ReadOnly)},
			))
		}
		fields = append(
			fields,
			requestidempotency.Field{Name: "additional_volumes", Value: requestidempotency.List(mounts...)},
		)
	}
	for _, field := range []struct {
		name  string
		value *int
	}{
		{"shm_size_mib", settings.ShmSizeMiB},
		{"health_interval_seconds", settings.HealthIntervalSeconds},
		{"health_timeout_seconds", settings.HealthTimeoutSeconds},
		{"health_start_period_seconds", settings.HealthStartPeriodSeconds},
		{"health_retries", settings.HealthRetries},
	} {
		if field.value != nil {
			fields = append(fields,
				requestidempotency.Field{Name: field.name, Value: requestidempotency.Integer(int64(*field.value))})
		}
	}
	if settings.Parameters != nil {
		fields = append(fields,
			requestidempotency.Field{Name: "parameters", Value: requestidempotency.String(*settings.Parameters)})
	}
	if settings.ConfigFile != nil {
		fields = append(fields,
			requestidempotency.Field{Name: "config_file", Value: requestidempotency.String(*settings.ConfigFile)})
	}
	return fields, nil
}
