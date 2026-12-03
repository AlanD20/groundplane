package releaseoperation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/servicelifecycle"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const reviewedRollbackKind = "service-rollback-reviewed"

// OperatorRollbackReview binds an explicitly selected historical Release and the
// current Service, serving runtime, local Host and Blueprint authority.
type OperatorRollbackReview struct {
	ServiceID                   string                             `json:"service_id"`
	ProjectID                   string                             `json:"project_id"`
	TenantID                    string                             `json:"tenant_id"`
	EnvironmentID               string                             `json:"environment_id"`
	Target                      string                             `json:"target"`
	Source                      deploySource                       `json:"source"`
	Historical                  releasequeries.ExactRollbackSource `json:"historical"`
	Workload                    operatorDeployGuard                `json:"workload"`
	HostConditions              []keyvalue.Condition               `json:"host_conditions"`
	AcknowledgedRuntimeRevision int64                              `json:"acknowledged_runtime_revision"`
}

func (service *Service) ReviewOperatorRollback(
	ctx context.Context,
	serviceID, releaseID string,
) (OperatorRollbackReview, error) {
	if ids.Validate(ids.KindService, serviceID) != nil || ids.Validate(ids.KindDeployment, releaseID) != nil {
		return OperatorRollbackReview{}, errs.New(
			errs.KindValidationFailed,
			"Reviewed Rollback requires a Service and historical Release ID",
		)
	}
	ctx = imagefence.WithScope(ctx)
	stored, err := service.services.GetService(ctx, serviceID)
	if err != nil {
		return OperatorRollbackReview{}, err
	}
	scope, err := service.ledger.LoadPlanningScope(ctx, stored.Record.EnvironmentID)
	if err != nil {
		return OperatorRollbackReview{}, err
	}
	if scope.Project.Record.TenantID == "" {
		return OperatorRollbackReview{}, errs.New(
			errs.KindValidationFailed,
			"Reviewed Rollback requires a tenant application Service",
		)
	}
	planning, err := service.ledger.LoadPlanningServices(ctx, scope, []string{serviceID})
	if err != nil {
		return OperatorRollbackReview{}, err
	}
	selected := planning[0]
	if selected.Projection.ActiveOperationID != "" {
		return OperatorRollbackReview{}, staleOperatorRollback()
	}
	source, historical, err := service.ledger.SelectRollbackByID(ctx, scope, selected, releaseID)
	if err != nil {
		return OperatorRollbackReview{}, err
	}
	candidate, err := service.historicalImageCandidate(ctx, scope, selected, source, "")
	if err != nil {
		return OperatorRollbackReview{}, err
	}
	candidates := []releaseCandidateInput{candidate}
	if err := service.sealCandidates(ctx, candidates); err != nil {
		return OperatorRollbackReview{}, err
	}
	seal := candidates[0].workload
	host, err := service.ledger.ReadReleaseHostBinding(ctx, scope.ReadRevision)
	if err != nil {
		return OperatorRollbackReview{}, err
	}
	currentRuntime, err := servicelifecycle.CaptureAcknowledgedRuntime(ctx, service.ledger,
		keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection]{ReadRevision: scope.ReadRevision},
		scope.Environment.Record.ID, serviceID)
	if err != nil {
		return OperatorRollbackReview{}, err
	}
	defer currentRuntime.Clear()
	if currentRuntime.HostID != host.Binding.HostID ||
		currentRuntime.Release.ServingReleaseID != candidate.priorReleaseID {
		return OperatorRollbackReview{}, staleOperatorRollback()
	}
	return OperatorRollbackReview{
		ServiceID: serviceID, EnvironmentID: scope.Environment.Record.ID, ProjectID: scope.Project.Record.ID, TenantID: scope.Tenant.Record.ID,
		Target: strings.Join(
			[]string{
				scope.Tenant.Record.Slug,
				scope.Project.Record.Slug,
				scope.Environment.Record.Name,
				selected.Service.Record.Desired.Name,
			},
			" / ",
		),
		Source: deploySource{
			TenantRevision: scope.Tenant.Revision, ProjectRevision: scope.Project.Revision, EnvironmentRevision: scope.Environment.Revision,
			DesiredRevision: scope.Compose.Revision, EpochRevision: scope.EnvironmentEpochRevision,
		},
		Historical: historical, HostConditions: host.Conditions, AcknowledgedRuntimeRevision: currentRuntime.RuntimeRevision,
		Workload: operatorDeployGuard{
			HostID: host.Binding.HostID, ServingReleaseID: candidate.priorReleaseID, RuntimeRevision: services.ServiceRuntimeRevision(selected.Service),
			ProjectionRevision: selected.ProjectionRevision, Image: seal.RequestedReference, LocalImageID: seal.LocalImageID,
			Tag: candidate.tag, Strategy: candidate.strategy, OnFailure: candidate.onFailure, Replicas: seal.ReplicaCount,
		},
	}, nil
}

func (service *Service) RollbackOperatorReviewed(
	ctx context.Context,
	review OperatorRollbackReview,
	key string,
) (idempotency.IdempotencyResponse, error) {
	guards, err := review.conditions()
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	payload, err := json.Marshal(review)
	if err != nil {
		return idempotency.IdempotencyResponse{}, errs.Wrap(errs.KindInternal, err)
	}
	fingerprint := sha256.Sum256(payload)
	body := requestidempotency.JSONBody(requestidempotency.Object(
		requestidempotency.Field{Name: "release_id", Value: requestidempotency.String(review.Historical.ReleaseID)},
		requestidempotency.Field{Name: "review", Value: requestidempotency.String(hex.EncodeToString(fingerprint[:]))},
	))
	locator, protected, durable, replay, err := service.begin(
		ctx,
		review.EnvironmentID,
		http.MethodPost,
		serviceRollbackRoute,
		review.ServiceID,
		key,
		body,
	)
	if err != nil || replay != nil {
		if replay != nil {
			return *replay, nil
		}
		return idempotency.IdempotencyResponse{}, err
	}
	defer protected.Destroy()
	defer clear(durable.Ciphertext)
	current, err := service.services.GetService(ctx, review.ServiceID)
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	if current.Record.EnvironmentID != review.EnvironmentID {
		return idempotency.IdempotencyResponse{}, staleOperatorRollback()
	}
	scope := workexecution.Scope{
		TenantID:      review.TenantID,
		ProjectID:     review.ProjectID,
		EnvironmentID: review.EnvironmentID,
	}
	return publishReleaseRequest(ctx, service, scope, review.ServiceID, current.Record.Desired.Name,
		workexecution.ActionRollback, reviewedRollbackKind, nil, review, locator, durable, protected, nil, guards...)
}

func (review OperatorRollbackReview) conditions() ([]keyvalue.Condition, error) {
	if ids.Validate(ids.KindTenant, review.TenantID) != nil || ids.Validate(ids.KindProject, review.ProjectID) != nil ||
		ids.Validate(
			ids.KindEnvironment,
			review.EnvironmentID,
		) != nil || ids.Validate(ids.KindService, review.ServiceID) != nil ||
		ids.Validate(
			ids.KindHost,
			review.Workload.HostID,
		) != nil || ids.Validate(ids.KindDeployment, review.Workload.ServingReleaseID) != nil ||
		review.Workload.ServingReleaseID == review.Historical.ReleaseID || review.AcknowledgedRuntimeRevision <= 0 ||
		review.Source.TenantRevision <= 0 || review.Source.ProjectRevision <= 0 ||
		review.Source.EnvironmentRevision <= 0 || review.Source.DesiredRevision <= 0 || review.Source.EpochRevision < 0 ||
		review.Workload.RuntimeRevision < 0 || review.Workload.ProjectionRevision <= 0 ||
		release.ValidateWorkloadSeal(release.WorkloadSeal{
			RequestedReference: review.Workload.Image, LocalImageID: review.Workload.LocalImageID, ReplicaCount: review.Workload.Replicas,
		}) != nil || len(review.HostConditions) != 3 {
		return nil, errs.New(errs.KindValidationFailed, "Operator Rollback review is invalid")
	}
	historical, err := review.Historical.Conditions(review.EnvironmentID, review.ServiceID)
	if err != nil {
		return nil, err
	}
	guards := review.Source.operatorConditions(review.TenantID, review.ProjectID, review.EnvironmentID)
	guards = append(guards, review.Workload.conditions(review.ServiceID)...)
	guards = append(guards, review.HostConditions...)
	guards = append(
		guards,
		keyvalue.Condition{
			Key:         serviceruntimerecord.Key(review.ServiceID),
			ModRevision: review.AcknowledgedRuntimeRevision,
		},
	)
	return append(guards, historical...), nil
}

func (service *Service) prepareAcceptedReviewedRollback(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	_ int64,
	_ time.Time,
	review OperatorRollbackReview,
) (taskdependencies.Prepared, error) {
	ctx = imagefence.WithScope(ctx)
	target := task.Task
	if _, err := review.conditions(); err != nil {
		return taskdependencies.Prepared{}, err
	}
	if review.ServiceID != target.TargetID || review.EnvironmentID != target.Scope.EnvironmentID ||
		review.ProjectID != target.Scope.ProjectID || review.TenantID != target.Scope.TenantID {
		return taskdependencies.Prepared{}, staleOperatorRollback()
	}
	scope, err := service.ledger.LoadPlanningScope(ctx, target.Scope.EnvironmentID)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if !review.Source.matches(target.Scope, scope) || review.Source.EpochRevision != scope.EnvironmentEpochRevision {
		return taskdependencies.Prepared{}, staleOperatorRollback()
	}
	planning, err := service.ledger.LoadPlanningServices(ctx, scope, []string{target.TargetID})
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if !review.Workload.matches(planning[0]) {
		return taskdependencies.Prepared{}, staleOperatorRollback()
	}
	source, historical, err := service.ledger.SelectRollbackByID(ctx, scope, planning[0], review.Historical.ReleaseID)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	host, err := service.ledger.ReadReleaseHostBinding(ctx, scope.ReadRevision)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if historical != review.Historical || host.Binding.HostID != review.Workload.HostID ||
		!slices.Equal(host.Conditions, review.HostConditions) {
		return taskdependencies.Prepared{}, staleOperatorRollback()
	}
	candidate, err := service.historicalImageCandidate(ctx, scope, planning[0], source, "")
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	candidate.rollbackSource, candidate.operatorRollback = source.ID, &review
	return service.prepareServiceWork(ctx, scope, candidate, target)
}

func staleOperatorRollback() error {
	return errs.New(
		errs.KindStateConflict,
		"The approved Rollback no longer matches the Service, Host, serving Release, or retained source",
	)
}

func preparedRollbackConditions(
	review *OperatorRollbackReview,
	request etcd.DirectReleasePreparation,
) ([]keyvalue.Condition, error) {
	if review == nil {
		return nil, nil
	}
	predecessor := request.Predecessor
	if request.Intent.RollbackSourceReleaseID != review.Historical.ReleaseID ||
		request.Intent.PriorServingReleaseID != review.Workload.ServingReleaseID ||
		request.Configuration.Placement.HostID != review.Workload.HostID ||
		predecessor.Serving == nil ||
		predecessor.Serving.ServingReleaseID != review.Workload.ServingReleaseID ||
		predecessor.RuntimeRevision != review.AcknowledgedRuntimeRevision ||
		predecessor.ProjectionRevision != review.Workload.ProjectionRevision {
		return nil, staleOperatorRollback()
	}
	source, err := review.Historical.Conditions(review.EnvironmentID, review.ServiceID)
	if err != nil {
		return nil, err
	}
	guards := review.Workload.conditions(review.ServiceID)
	guards = append(
		guards,
		keyvalue.Condition{
			Key:         serviceruntimerecord.Key(review.ServiceID),
			ModRevision: review.AcknowledgedRuntimeRevision,
		},
	)
	return append(guards, source...), nil
}
