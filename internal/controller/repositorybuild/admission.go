// Package repositorybuild owns native repository Build Tasks and their receipts.
package repositorybuild

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	acceptedKind     = "repository-build"
	buildRoute       = "/git-deployment-builds"
	maximumBuildTime = 30 * time.Minute
)

type Service struct {
	submitter *acceptedaction.Submitter
	intents   *requestidempotency.Coordinator
	replays   *etcd.IdempotencyRepository
	delivery  GitAuthority
	builder   Executor
	queue     *workqueue.Repository
	store     interface {
		GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
	}
}

type GitAuthority interface {
	AuthorizeManagedBuild(context.Context, gitdelivery.ManagedBuildInput, string) ([]keyvalue.Condition, error)
}

func New(submitter *acceptedaction.Submitter, intents *requestidempotency.Coordinator,
	replays *etcd.IdempotencyRepository, delivery GitAuthority, store workqueue.Store, builder Executor,
) (*Service, error) {
	if submitter == nil || intents == nil || replays == nil || delivery == nil || store == nil || builder == nil {
		return nil, errs.New(errs.KindInternal, "repository Build admission dependencies are incomplete")
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		return nil, err
	}
	return &Service{
		submitter: submitter,
		intents:   intents,
		replays:   replays,
		delivery:  delivery,
		builder:   builder,
		queue:     queue,
		store:     store,
	}, nil
}

// Submit uses the Git operation as the native Task's replay key. An ambiguous
// commit response is resolved without creating another Build.
func (service *Service) Submit(ctx context.Context, input gitdelivery.ManagedBuildInput) (string, error) {
	guards := input.Authority
	input.Authority = nil
	if len(guards) == 0 {
		return "", errs.New(errs.KindRequestForbidden, "repository Build lacks its durable Git operation authority")
	}
	fingerprint, err := fingerprint(input)
	if err != nil {
		return "", err
	}
	binding := input.Binding
	environment := binding.EnvironmentID
	version, digest, err := requestidempotency.Canonicalize(ctx, requestidempotency.CanonicalIntentV1{
		Method: http.MethodPost, Route: buildRoute,
		Scope: requestidempotency.Scope{Kind: requestidempotency.ScopeEnvironment, ID: environment},
		Query: requestidempotency.Object(), Body: requestidempotency.JSONBody(requestidempotency.Object(
			requestidempotency.Field{Name: "capture", Value: requestidempotency.String(fingerprint)},
		)),
	})
	if err != nil {
		return "", err
	}
	defer digest.Destroy()
	evidence, err := service.intents.ProtectIntent(ctx, version, digest)
	if err != nil {
		return "", err
	}
	defer evidence.Destroy()
	locator := idempotency.IdempotencyLocator{
		ScopeKind: idempotency.IdempotencyScopeEnvironment, ScopeID: environment,
		Method: http.MethodPost, Route: buildRoute, Key: input.RequestID,
	}
	existing, found, err := service.intents.ResolveOperationRootExisting(ctx, service.replays, locator, evidence)
	if err != nil {
		return "", err
	}
	if found {
		if existing.Kind != requestidempotency.ResolutionReplay {
			return "", errs.New(errs.KindInternal, "repository Build replay is invalid")
		}
		return acceptedTaskID(existing.Response)
	}
	intent, err := evidence.DurableRecord()
	if err != nil {
		return "", err
	}
	defer clear(intent.Ciphertext)
	at := time.Now().UTC()
	task := workexecution.Task{
		ID: ids.New(ids.KindTask), Actor: workexecution.SystemActor, Action: workexecution.ActionBuild,
		TargetID: binding.ServiceID, TargetName: "Repository image",
		Scope: workexecution.Scope{
			TenantID:      binding.TenantID,
			ProjectID:     binding.ProjectID,
			EnvironmentID: environment,
		},
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(acceptedaction.QueueTimeout),
	}
	response, err := acceptedaction.Submit(ctx, service.submitter, acceptedaction.Submission{
		Task: task, Kind: acceptedKind, Locator: locator, Intent: intent, Evidence: evidence, Guards: guards,
	}, input)
	if err != nil {
		return "", err
	}
	return acceptedTaskID(response)
}

func (service *Service) Accepted() taskdependencies.Registration {
	return acceptedaction.Registration(service.submitter, acceptedKind, workexecution.ActionBuild,
		ids.KindService, service.prepareAccepted)
}

func (service *Service) prepareAccepted(ctx context.Context, accepted workqueue.TaskSnapshot, _ int64, at time.Time,
	input gitdelivery.ManagedBuildInput,
) (taskdependencies.Prepared, error) {
	task := workexecution.CloneTask(accepted.Task)
	if task.TargetID != input.Binding.ServiceID || task.Scope.EnvironmentID != input.Binding.EnvironmentID ||
		task.Scope.ProjectID != input.Binding.ProjectID || task.Scope.TenantID != input.Binding.TenantID {
		return taskdependencies.Prepared{}, errs.New(errs.KindStateConflict, "repository Build scope changed")
	}
	guards, err := service.delivery.AuthorizeManagedBuild(ctx, input, task.ID)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	digest, err := fingerprint(input)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	plan := workexecution.Input{ID: ids.DeriveAt(ids.KindPlan, task.CreatedAt, task.ID, acceptedKind), SHA256: digest}
	itemID := ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, acceptedKind)
	task.Intent, task.ExpectedItems, task.UpdatedAt = plan, 1, at
	item := workexecution.Item{
		ID: itemID, TaskID: task.ID, Operation: workexecution.RepositoryBuild,
		TargetID: task.TargetID, Placement: workexecution.Placement{Executor: workexecution.Controller},
		Input: &plan, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		Claims:    []workexecution.Claim{{ScopeID: task.TargetID}, {ScopeID: builderSlotID()}},
		CreatedAt: at, UpdatedAt: at, Deadline: acceptedaction.ExecutionDeadline(task, at, maximumBuildTime),
	}
	graph := []workexecution.Item{item}
	if err := workexecution.ValidateGraph(task, graph); err != nil {
		return taskdependencies.Prepared{}, err
	}
	value, err := recordcodec.Encode(captureKind, input)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	key := captureKey(itemID)
	return taskdependencies.Prepared{Task: task, Graph: graph, Authority: workqueue.Change{
		Conditions: append(guards, keyvalue.Condition{Key: key}),
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	}}, nil
}

const captureKind = "repository_build_capture"

func captureKey(workID string) string { return "/v1/execution/repository-build/input/" + workID }

func builderSlotID() string {
	return ids.DeriveAt(
		ids.KindComponent,
		time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
		"groundplane-platform",
		acceptedKind,
	)
}

func fingerprint(input gitdelivery.ManagedBuildInput) (string, error) {
	binding := input.Binding
	if binding.BuildMode != gitdelivery.BuildManaged || binding.Validate() != nil || len(input.Authority) != 0 ||
		ids.Validate(ids.KindOperation, input.RequestID) != nil || !nonzeroHex(input.SourceCommit, 20) ||
		input.ImageRepository != gitdelivery.ImageRepository(binding.Target, input.RequestID) {
		return "", errs.New(errs.KindValidationFailed, "invalid captured repository Build")
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func nonzeroHex(value string, length int) bool {
	bytes, err := hex.DecodeString(value)
	if err != nil || len(bytes) != length || hex.EncodeToString(bytes) != value {
		return false
	}
	for _, part := range bytes {
		if part != 0 {
			return true
		}
	}
	return false
}

func acceptedTaskID(response idempotency.IdempotencyResponse) (string, error) {
	defer clear(response.Body)
	var accepted api.TaskAccepted
	if response.Status != http.StatusAccepted || response.ContentKind != "application/json" ||
		json.Unmarshal(response.Body, &accepted) != nil || ids.Validate(ids.KindTask, accepted.TaskID) != nil {
		return "", errs.New(errs.KindInternal, "repository Build accepted response is invalid")
	}
	return accepted.TaskID, nil
}
