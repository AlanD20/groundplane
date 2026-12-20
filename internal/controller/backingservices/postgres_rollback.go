package backingservices

import (
	"context"
	"net/http"
	"slices"
	"time"

	backingmodel "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	PostgresRollbackApplyRoute = backingmodel.PostgresRollbackApplyRoute
	acceptedPostgresRollback   = workqueue.BackingInstanceRollbackPreparationKind
)

type PostgresRollbackReviewRequest struct {
	BackingProjectID       string
	RestoreTaskID          string
	DiscardCandidateWrites bool
}

type PostgresRollbackReview struct {
	ApplyAvailable          bool
	Approval                workexecution.Input
	CandidateMayHaveWritten bool
	DiscardCandidateWrites  bool
	OriginalVolumeID        string
	CandidateVolumeID       string
	OriginalBlueprintID     string
}

type PostgresRollbackApplyRequest struct {
	BackingProjectID       string              `json:"backing_project_id"`
	RestoreTaskID          string              `json:"restore_task_id"`
	DiscardCandidateWrites bool                `json:"discard_candidate_writes"`
	Approval               workexecution.Input `json:"approval"`
	After                  []string            `json:"after,omitempty"`
}

type postgresRollbackOwnerReader interface {
	ReadBackingBackupTaskAcceptance(context.Context, string) (etcd.BackupTaskAcceptance, error)
}

type postgresRollbackLedger interface {
	ReadPostgresRollbackReview(
		context.Context,
		string,
		string,
		string,
		bool,
	) (backingchange.PostgresRollbackReviewSource, error)
	PrepareDirectPostgresRollbackWork(
		context.Context,
		*backupplanning.Planner,
		workqueue.TaskSnapshot,
		string,
		workexecution.Input,
		bool,
		time.Time,
	) (
		backingchange.PreparedPostgresRollback, error)
	PrepareManagedPostgresRollbackWork(
		context.Context,
		*backupplanning.Planner,
		workqueue.TaskSnapshot,
		string,
		workexecution.Input,
		bool,
		time.Time,
	) (
		backingchange.PreparedPostgresRollback, error)
}

// PostgresRollbackReadiness verifies that the exact source host can execute a
// rollback, returning comparisons that fence its capability at admission.
type PostgresRollbackReadiness func(context.Context, backingchange.PostgresRollbackReviewSource) ([]keyvalue.Condition, error)

type PostgresRollbackService struct {
	ledger    postgresRollbackLedger
	planner   *backupplanning.Planner
	owners    postgresRollbackOwnerReader
	accepted  *acceptedaction.Submitter
	replay    requestidempotency.EvidenceRepository
	intents   *requestidempotency.Coordinator
	readiness PostgresRollbackReadiness
}

func NewPostgresRollbackService(
	ledger postgresRollbackLedger,
	planner *backupplanning.Planner,
	owners postgresRollbackOwnerReader,
	accepted *acceptedaction.Submitter,
	replay requestidempotency.EvidenceRepository,
	intents *requestidempotency.Coordinator,
	readiness PostgresRollbackReadiness,
) (*PostgresRollbackService, error) {
	if ledger == nil || planner == nil || owners == nil || accepted == nil || replay == nil || intents == nil ||
		readiness == nil {
		return nil, errs.New(errs.KindInternal, "Backing Service rollback dependencies are incomplete")
	}
	return &PostgresRollbackService{
		ledger:    ledger,
		planner:   planner,
		owners:    owners,
		accepted:  accepted,
		replay:    replay,
		intents:   intents,
		readiness: readiness,
	}, nil
}

func (service *PostgresRollbackService) Review(
	ctx context.Context,
	input PostgresRollbackReviewRequest,
) (PostgresRollbackReview, error) {
	if ctx == nil || ids.Validate(ids.KindProject, input.BackingProjectID) != nil ||
		ids.Validate(ids.KindTask, input.RestoreTaskID) != nil {
		return PostgresRollbackReview{}, invalidPostgresRollback()
	}
	source, err := service.ledger.ReadPostgresRollbackReview(ctx, input.BackingProjectID, input.RestoreTaskID,
		ids.New(ids.KindPlan), input.DiscardCandidateWrites)
	if err != nil {
		return PostgresRollbackReview{}, err
	}
	applyAvailable := true
	if source.Plan.Mode == backingmodel.Managed {
		if _, err := service.readiness(ctx, source); err != nil {
			if kind, _ := errs.KindOf(err); kind != errs.KindRequestUnavailable {
				return PostgresRollbackReview{}, err
			}
			applyAvailable = false
		}
	}
	return PostgresRollbackReview{
		ApplyAvailable:          applyAvailable,
		Approval:                source.Approval,
		CandidateMayHaveWritten: source.Plan.CandidateMayHaveWritten,
		DiscardCandidateWrites:  source.Plan.Request.DiscardCandidateWrites,
		OriginalVolumeID:        source.Plan.Request.Retained.VolumeID,
		CandidateVolumeID:       source.Plan.Candidate.VolumeID,
		OriginalBlueprintID:     source.OriginalBlueprintID,
	}, nil
}

func (service *PostgresRollbackService) Apply(
	ctx context.Context,
	key string,
	input PostgresRollbackApplyRequest,
) (idempotency.IdempotencyResponse, error) {
	var zero idempotency.IdempotencyResponse
	if ctx == nil || ids.Validate(ids.KindProject, input.BackingProjectID) != nil ||
		ids.Validate(ids.KindTask, input.RestoreTaskID) != nil ||
		ids.Validate(ids.KindPlan, input.Approval.ID) != nil ||
		input.Approval.Validate() != nil {
		return zero, invalidPostgresRollback()
	}
	input.After = slices.Clone(input.After)
	locator := idempotency.IdempotencyLocator{Method: http.MethodPost, Route: PostgresRollbackApplyRoute,
		ScopeKind: idempotency.IdempotencyScopeProject, ScopeID: input.BackingProjectID, Key: key}
	if err := idempotency.ValidateIdempotencyLocator(locator); err != nil {
		return zero, err
	}
	version, digest, err := canonicalPostgresRollbackApply(ctx, input)
	if err != nil {
		return zero, err
	}
	defer digest.Destroy()
	evidence, err := service.intents.ProtectIntent(ctx, version, digest)
	if err != nil {
		return zero, err
	}
	defer evidence.Destroy()
	resolved, existing, err := service.intents.ResolveExisting(ctx, service.replay, locator, evidence)
	if err != nil || existing {
		return resolved.Response, err
	}
	source, guards, err := service.confirmApply(ctx, input)
	if err != nil {
		return zero, err
	}
	owner, err := service.owners.ReadBackingBackupTaskAcceptance(ctx, input.BackingProjectID)
	if err != nil {
		return zero, err
	}
	scope := workexecution.Scope{ProjectID: source.Forward.BackingProject, EnvironmentID: source.Forward.Environment}
	if owner.Owner.ProjectID != scope.ProjectID || owner.Owner.EnvironmentID != scope.EnvironmentID ||
		owner.Owner.TenantID != "" {
		return zero, invalidPostgresRollback()
	}
	guards, err = keyvalue.MergeExactGuards(guards, owner.Guards)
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
		Action:     workexecution.ActionRollback,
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
		acceptedaction.Submission{Task: task, Kind: acceptedPostgresRollback,
			Locator: locator, Intent: intent, Evidence: evidence, Guards: guards},
		input,
	)
}

func canonicalPostgresRollbackApply(
	ctx context.Context,
	input PostgresRollbackApplyRequest,
) (requestidempotency.Version, *requestidempotency.Digest, error) {
	return requestidempotency.Canonicalize(ctx, requestidempotency.CanonicalIntentV1{
		Method: http.MethodPost, Route: PostgresRollbackApplyRoute,
		Scope: requestidempotency.Scope{Kind: requestidempotency.ScopeProject, ID: input.BackingProjectID},
		Path: []requestidempotency.PathBinding{
			{Name: "project_id", Value: input.BackingProjectID},
			{Name: "restore_task_id", Value: input.RestoreTaskID},
		},
		Query: requestidempotency.Object(), Body: requestidempotency.JSONBody(requestidempotency.Object(
			requestidempotency.Field{Name: "review_id", Value: requestidempotency.String(input.Approval.ID)},
			requestidempotency.Field{Name: "approval_sha256", Value: requestidempotency.String(input.Approval.SHA256)},
			requestidempotency.Field{
				Name:  "discard_candidate_writes",
				Value: requestidempotency.Bool(input.DiscardCandidateWrites),
			},
			requestidempotency.Field{Name: "after", Value: acceptedaction.AfterValue(input.After)},
		)),
	})
}

func (service *PostgresRollbackService) confirmApply(ctx context.Context, input PostgresRollbackApplyRequest) (
	backingchange.PostgresRollbackReviewSource, []keyvalue.Condition, error,
) {
	var zero backingchange.PostgresRollbackReviewSource
	source, err := service.ledger.ReadPostgresRollbackReview(ctx, input.BackingProjectID, input.RestoreTaskID,
		input.Approval.ID, input.DiscardCandidateWrites)
	if err != nil {
		return zero, nil, err
	}
	if source.Approval != input.Approval || source.Plan.Request.DiscardCandidateWrites != input.DiscardCandidateWrites {
		return zero, nil, invalidPostgresRollback()
	}
	ready, err := service.readiness(ctx, source)
	if err != nil {
		return zero, nil, err
	}
	guards, err := keyvalue.MergeExactGuards(source.Conditions, ready)
	return source, guards, err
}

func (service *PostgresRollbackService) AcceptedPreparations() []taskdependencies.Registration {
	return []taskdependencies.Registration{acceptedaction.Registration(service.accepted, acceptedPostgresRollback,
		workexecution.ActionRollback, ids.KindProject, service.prepareAcceptedRollback)}
}

func (service *PostgresRollbackService) prepareAcceptedRollback(ctx context.Context, snapshot workqueue.TaskSnapshot,
	_ int64, at time.Time, input PostgresRollbackApplyRequest,
) (taskdependencies.Prepared, error) {
	var zero taskdependencies.Prepared
	task := snapshot.Task
	if task.Actor != workexecution.OperatorActor || task.Action != workexecution.ActionRollback ||
		task.Scope.TenantID != "" ||
		task.Scope.ProjectID != input.BackingProjectID ||
		task.TargetID != input.BackingProjectID ||
		!slices.Equal(task.After, input.After) {
		return zero, invalidPostgresRollback()
	}
	source, guards, err := service.confirmApply(ctx, input)
	if err != nil {
		return zero, err
	}
	if task.Scope.EnvironmentID != source.Forward.Environment {
		return zero, invalidPostgresRollback()
	}
	prepare := service.ledger.PrepareDirectPostgresRollbackWork
	if source.Plan.Mode == backingmodel.Managed {
		prepare = service.ledger.PrepareManagedPostgresRollbackWork
	}
	native, err := prepare(ctx, service.planner, snapshot,
		input.RestoreTaskID, input.Approval, input.DiscardCandidateWrites, at)
	if err != nil {
		return zero, err
	}
	authority, err := workqueue.JoinChanges(native.Authority, workqueue.Change{Conditions: guards})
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

func invalidPostgresRollback() error {
	return errs.New(
		errs.KindStateConflict,
		"Backing Service rollback differs from the exact reviewed source Task or approval",
	)
}
