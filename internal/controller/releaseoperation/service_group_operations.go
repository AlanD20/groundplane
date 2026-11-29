package releaseoperation

import (
	"context"
	"net/http"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	etcdrg "github.com/AlanD20/groundplane/internal/infra/etcd/releasegroup"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
)

const (
	releaseGroupDeployRoute   = "/release-groups/{id}/deploy"
	releaseGroupRollbackRoute = "/release-groups/{id}/rollback"
)

func (service *Service) DeployReleaseGroup(
	ctx context.Context,
	groupID string,
	request domain.GroupDeployInput,
	idempotencyKey string,
) (idempotencyrecord.IdempotencyResponse, error) {
	ctx = imagefence.WithScope(ctx)
	current, err := service.groups.Get(ctx, groupID)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	body := requestidempotency.JSONBody(requestidempotency.Object(
		requestidempotency.Field{
			Name:  "tag",
			Value: requestidempotency.String(request.Tag),
		},
		requestidempotency.Field{Name: "after", Value: releaseAfterValue(request.After)},
	))
	locator, protected, durable, replay, err := service.begin(
		ctx, current.Group.EnvironmentID, http.MethodPost, releaseGroupDeployRoute, groupID,
		idempotencyKey, body,
	)
	if err != nil || replay != nil {
		if replay != nil {
			return *replay, nil
		}
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	defer protected.Destroy()
	defer clear(durable.Ciphertext)
	return acceptReleaseRequest(
		ctx,
		service,
		current.Group.EnvironmentID,
		groupID,
		current.Group.Name,
		workexecution.ActionDeploy,
		"group-deploy",
		request.After,
		request,
		locator,
		durable,
		protected,
	)
}

func (service *Service) RollbackReleaseGroup(
	ctx context.Context,
	groupID string,
	request domain.GroupRollbackInput,
	idempotencyKey string,
) (idempotencyrecord.IdempotencyResponse, error) {
	ctx = imagefence.WithScope(ctx)
	current, err := service.groups.Get(ctx, groupID)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	locator, protected, durable, replay, err := service.begin(
		ctx, current.Group.EnvironmentID, http.MethodPost, releaseGroupRollbackRoute, groupID,
		idempotencyKey, groupRollbackRequestBody(request),
	)
	if err != nil || replay != nil {
		if replay != nil {
			return *replay, nil
		}
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	defer protected.Destroy()
	defer clear(durable.Ciphertext)
	return acceptReleaseRequest(
		ctx,
		service,
		current.Group.EnvironmentID,
		groupID,
		current.Group.Name,
		workexecution.ActionRollback,
		"group-rollback",
		request.After,
		request,
		locator,
		durable,
		protected,
	)
}

func (service *Service) PreviewReleaseGroupRollback(
	ctx context.Context,
	groupID string,
	input domain.GroupRollbackPreviewInput,
) (domain.GroupRollbackPreview, error) {
	current, err := service.groups.Get(ctx, groupID)
	if err != nil {
		return domain.GroupRollbackPreview{}, err
	}
	selection, err := service.selectGroupRollback(
		ctx,
		current.Group.EnvironmentID,
		groupID,
		input.Tag,
		nil,
	)
	if err != nil {
		return domain.GroupRollbackPreview{}, err
	}
	sources := make([]domain.RollbackSource, len(selection.candidates))
	for index, candidate := range selection.candidates {
		sources[index] = domain.RollbackSource{
			ServiceID: candidate.planning.Service.Record.Desired.ID,
			ReleaseID: candidate.rollbackSource,
			Tag:       candidate.tag,
		}
	}
	return domain.GroupRollbackPreview{
		GroupID:  groupID,
		Revision: selection.scope.ReadRevision,
		Sources:  sources,
	}, nil
}

type groupRollbackSelection struct {
	scope      releasequeries.ReleasePlanningScope
	group      etcdrg.Versioned
	candidates []releaseCandidateInput
}

func (service *Service) selectGroupRollback(
	ctx context.Context,
	environmentID, groupID string,
	tag *string,
	revision *int64,
) (groupRollbackSelection, error) {
	var scope releasequeries.ReleasePlanningScope
	var err error
	if revision == nil {
		scope, err = service.ledger.LoadPlanningScope(ctx, environmentID)
	} else {
		scope, err = service.ledger.LoadPlanningScopeAtRevision(ctx, environmentID, *revision)
	}
	if err != nil {
		return groupRollbackSelection{}, err
	}
	group, err := service.groups.GetAtRevision(ctx, groupID, scope.ReadRevision)
	if err != nil {
		return groupRollbackSelection{}, err
	}
	planning, err := service.ledger.LoadPlanningServices(ctx, scope, group.Group.Order)
	if err != nil {
		return groupRollbackSelection{}, err
	}
	candidates := make([]releaseCandidateInput, len(planning))
	explicitTag := ""
	if tag != nil {
		explicitTag = *tag
	}
	for index := range planning {
		candidates[index], err = service.rollbackCandidate(
			ctx,
			scope,
			planning[index],
			explicitTag,
			domain.OnFailure(group.Group.OnFailure),
		)
		if err != nil {
			return groupRollbackSelection{}, err
		}
	}
	return groupRollbackSelection{scope: scope, group: group, candidates: candidates}, nil
}

func groupRollbackRequestBody(request domain.GroupRollbackInput) requestidempotency.Body {
	fields := []requestidempotency.Field{{Name: "after", Value: releaseAfterValue(request.After)}}
	if request.Tag != nil {
		fields = append(
			fields,
			requestidempotency.Field{Name: "tag", Value: requestidempotency.String(*request.Tag)},
		)
	}
	if request.PreviewRevision != nil {
		fields = append(
			fields,
			requestidempotency.Field{
				Name:  "preview_revision",
				Value: requestidempotency.String(strconv.FormatInt(*request.PreviewRevision, 10)),
			},
		)
	}
	return requestidempotency.JSONBody(requestidempotency.Object(fields...))
}
