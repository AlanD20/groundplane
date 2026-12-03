package releaseoperation

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// OperatorDeployReview captures one exact native application deployment for
// approval. The operation must consume this review, never a new bare Deploy.
type OperatorDeployReview struct {
	ServiceID     string              `json:"service_id"`
	ProjectID     string              `json:"project_id"`
	TenantID      string              `json:"tenant_id"`
	EnvironmentID string              `json:"environment_id"`
	Target        string              `json:"target"`
	RequestedTag  string              `json:"requested_tag"`
	Source        deploySource        `json:"source"`
	Workload      operatorDeployGuard `json:"workload"`
}

type operatorDeployGuard struct {
	HostID             string           `json:"host_id"`
	ServingReleaseID   string           `json:"serving_release_id"`
	RuntimeRevision    int64            `json:"runtime_revision"`
	ProjectionRevision int64            `json:"projection_revision"`
	Image              string           `json:"image"`
	LocalImageID       string           `json:"local_image_id"`
	Tag                string           `json:"tag"`
	Strategy           domain.Strategy  `json:"strategy"`
	OnFailure          domain.OnFailure `json:"on_failure"`
	Replicas           uint32           `json:"replicas"`
}

func (service *Service) ReviewOperatorDeploy(ctx context.Context, serviceID, tag string) (OperatorDeployReview, error) {
	if ids.Validate(ids.KindService, serviceID) != nil || len(tag) > 128 {
		return OperatorDeployReview{}, errs.New(errs.KindValidationFailed, "Operator Deploy target or tag is invalid")
	}
	ctx = imagefence.WithScope(ctx)
	stored, err := service.services.GetService(ctx, serviceID)
	if err != nil {
		return OperatorDeployReview{}, err
	}
	scope, err := service.ledger.LoadPlanningScope(ctx, stored.Record.EnvironmentID)
	if err != nil {
		return OperatorDeployReview{}, err
	}
	if scope.Project.Record.TenantID == "" {
		return OperatorDeployReview{}, errs.New(
			errs.KindValidationFailed,
			"Operator Deploy requires a tenant application Service",
		)
	}
	planning, err := service.ledger.LoadPlanningServices(ctx, scope, []string{serviceID})
	if err != nil {
		return OperatorDeployReview{}, err
	}
	selected := planning[0]
	if selected.Projection.ActiveOperationID != "" {
		return OperatorDeployReview{}, staleOperatorDeploy()
	}
	candidate, err := service.deployCandidate(ctx, scope, selected, tag, "", "", "")
	if err != nil {
		return OperatorDeployReview{}, err
	}
	candidates := []releaseCandidateInput{candidate}
	if err := service.sealCandidates(ctx, candidates); err != nil {
		return OperatorDeployReview{}, err
	}
	seal := candidates[0].workload
	placement, err := service.ledger.ResolveReleaseHost(ctx, scope.ReadRevision)
	if err != nil {
		return OperatorDeployReview{}, err
	}
	return OperatorDeployReview{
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
		RequestedTag: tag,
		Source: deploySource{
			TenantRevision: scope.Tenant.Revision, ProjectRevision: scope.Project.Revision, EnvironmentRevision: scope.Environment.Revision,
			DesiredRevision: scope.Compose.Revision, EpochRevision: scope.EnvironmentEpochRevision,
		},
		Workload: operatorDeployGuard{
			HostID: placement.HostID, ServingReleaseID: candidate.priorReleaseID, RuntimeRevision: services.ServiceRuntimeRevision(selected.Service),
			ProjectionRevision: selected.ProjectionRevision, Image: seal.RequestedReference, LocalImageID: seal.LocalImageID,
			Tag: candidate.tag, Strategy: candidate.strategy, OnFailure: candidate.onFailure, Replicas: seal.ReplicaCount,
		},
	}, nil
}

func (service *Service) DeployOperatorReviewed(
	ctx context.Context,
	review OperatorDeployReview,
	key string,
) (idempotency.IdempotencyResponse, error) {
	if ids.Validate(ids.KindTenant, review.TenantID) != nil || ids.Validate(ids.KindProject, review.ProjectID) != nil ||
		ids.Validate(
			ids.KindEnvironment,
			review.EnvironmentID,
		) != nil || ids.Validate(ids.KindService, review.ServiceID) != nil ||
		ids.Validate(
			ids.KindHost,
			review.Workload.HostID,
		) != nil || !workloadimage.LocalIDValid(review.Workload.LocalImageID) ||
		review.Source.TenantRevision <= 0 || review.Source.ProjectRevision <= 0 || review.Source.EnvironmentRevision <= 0 ||
		review.Source.DesiredRevision <= 0 || review.Source.EpochRevision < 0 ||
		review.Workload.RuntimeRevision < 0 || review.Workload.ProjectionRevision < 0 || review.Workload.Replicas == 0 {
		return idempotency.IdempotencyResponse{}, errs.New(
			errs.KindValidationFailed,
			"Operator Deploy review is invalid",
		)
	}
	guards := review.Source.operatorConditions(review.TenantID, review.ProjectID, review.EnvironmentID)
	guards = append(guards, review.Workload.conditions(review.ServiceID)...)
	return service.deployService(
		ctx,
		review.ServiceID,
		domain.ServiceDeployInput{Tag: review.RequestedTag},
		key,
		guards,
		nil,
		nil,
		&review.Workload,
	)
}

func (source deploySource) operatorConditions(tenantID, projectID, environmentID string) []keyvalue.Condition {
	return []keyvalue.Condition{
		{Key: hierarchy.TenantKey(tenantID), ModRevision: source.TenantRevision},
		{Key: hierarchy.ProjectKey(projectID), ModRevision: source.ProjectRevision},
		{Key: hierarchy.EnvironmentKey(environmentID), ModRevision: source.EnvironmentRevision},
		{Key: blueprints.EnvironmentBlueprintHeadKey(environmentID), ModRevision: source.DesiredRevision},
		{Key: hierarchy.EnvironmentMutationEpochKey(environmentID), ModRevision: source.EpochRevision},
	}
}

func (guard operatorDeployGuard) conditions(serviceID string) []keyvalue.Condition {
	return []keyvalue.Condition{
		{Key: services.ServiceRuntimeKey(serviceID), ModRevision: guard.RuntimeRevision},
		{Key: releases.ReleaseProjectionKey(serviceID), ModRevision: guard.ProjectionRevision},
	}
}

func (guard operatorDeployGuard) matches(planning releasequeries.ReleasePlanningService) bool {
	return planning.Projection.ActiveOperationID == "" &&
		planning.Projection.ServingReleaseID == guard.ServingReleaseID &&
		planning.ProjectionRevision == guard.ProjectionRevision &&
		services.ServiceRuntimeRevision(planning.Service) == guard.RuntimeRevision
}

func (guard operatorDeployGuard) verify(candidate releaseCandidateInput, hostID string) error {
	if guard.HostID != hostID || candidate.priorReleaseID != guard.ServingReleaseID ||
		candidate.workload.LocalImageID != guard.LocalImageID || candidate.workload.RequestedReference != guard.Image ||
		candidate.tag != guard.Tag || candidate.strategy != guard.Strategy || candidate.onFailure != guard.OnFailure ||
		candidate.workload.ReplicaCount != guard.Replicas {
		return staleOperatorDeploy()
	}
	return nil
}

func staleOperatorDeploy() error {
	return errs.New(errs.KindStateConflict, "The approved Deploy no longer matches the Service, Host, or local image")
}
