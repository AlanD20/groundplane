package gitreleaserestoration

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (service *Service) ReconcileInterrupted(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) error {
	identity, previous := authorization.Identity(), view.Attempt.Attempt.Executor
	if view.CurrentExecutor || identity.Executor != workexecution.Agent ||
		identity.HostID != previous.HostID || identity.Generation <= previous.Generation {
		return conflict("Git restoration interruption requires its replacement Agent on the same Host")
	}
	if _, err := authorization.Conditions(); err != nil {
		return err
	}
	plan, err := service.loadPlan(ctx, view)
	if err != nil {
		return err
	}
	return service.ledger.ReconcileInterruptedGitReleaseRestoration(ctx, view, plan.Recovery,
		plan.Conditions, authorization, time.Now().UTC())
}
