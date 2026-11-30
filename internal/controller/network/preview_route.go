package network

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	corenetwork "github.com/AlanD20/groundplane/internal/core/network"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PreviewRouteAuthority seals scoped policy/connection conditions into native
// admission and the eventual metadata-only Route decision.
type PreviewRouteAuthority struct {
	Guards  []keyvalue.Condition
	Publish func(workexecution.Task) (workqueue.Change, error)
}

func (service *Service) CreatePreviewRoute(ctx context.Context, input corenetwork.CreateRouteRequest,
	idempotencyKey string, authority PreviewRouteAuthority,
) (corenetwork.MutationResponse, error) {
	if input.Host == "" || input.Path != "/" || input.Exposure != "public" || len(input.After) != 0 ||
		len(authority.Guards) == 0 || authority.Publish == nil {
		return corenetwork.MutationResponse{}, errs.New(
			errs.KindValidationFailed,
			"preview Route authority is incomplete",
		)
	}
	response, err := service.routeMutations.createRoute(ctx, api.RouteCreate{
		EnvironmentID: input.EnvironmentID, Host: input.Host, Path: input.Path, Exposure: string(input.Exposure),
		TargetServiceID: input.TargetServiceID, TargetPort: input.TargetPort,
	}, idempotencyKey, &authority)
	return projectMutationResponse(response), err
}
