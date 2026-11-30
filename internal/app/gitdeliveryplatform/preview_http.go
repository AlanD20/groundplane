package gitdeliveryplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/controller/gitgroupoperator"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewoperator"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewretry"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewstatus"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"golang.org/x/sync/errgroup"
)

type previewPolicyOperator = gitpreviewoperator.Operator
type previewCleanupOperator = gitpreviewretry.Operator

type previewHTTP struct {
	*previewPolicyOperator
	*gitpreviewstatus.Service
	*previewCleanupOperator
	receipts  *etcd.IdempotencyRepository
	replay    *requestidempotency.Coordinator
	store     keyvalue.Store
	queue     *workqueue.Repository
	policies  *gitpreviewpolicy.Repository
	admission PreviewMutationAdmission
}

type deliveryHTTP struct {
	handlers.GitDeliveryOperator
	group   handlers.GitGroupRunOperator
	preview handlers.ProjectPreviewOperator
}

func (delivery deliveryHTTP) GitGroupRuns() handlers.GitGroupRunOperator { return delivery.group }
func (delivery deliveryHTTP) ProjectPreviews() handlers.ProjectPreviewOperator {
	return delivery.preview
}

func (runtime *Runtime) configureGitGroupHTTP(store keyvalue.Store, queue *workqueue.Repository) error {
	operator, err := gitgroupoperator.New(store, runtime.Operator, queue)
	if err != nil {
		return err
	}
	runtime.groupHTTP = operator
	return nil
}

func (runtime *Runtime) configurePreviewHTTP(dependencies RuntimeDependencies, queue *workqueue.Repository) error {
	pools, err := dependencies.Config.AllocationPools()
	if err != nil {
		return err
	}
	connections, err := githubconnection.NewRepository(dependencies.Store, dependencies.Cipher)
	if err != nil {
		return err
	}
	policies, err := gitpreviewpolicy.NewRepository(dependencies.Store, connections)
	if err != nil {
		return err
	}
	policy, err := gitpreviewoperator.New(
		dependencies.Store,
		connections,
		dependencies.Replays,
		dependencies.Intents,
		pools.Environment,
		runtime.Operator,
	)
	if err != nil {
		return err
	}
	status, err := gitpreviewstatus.New(dependencies.Store, queue)
	if err != nil {
		return err
	}
	runtime.previewHTTP = &previewHTTP{
		previewPolicyOperator: policy, Service: status.WithDelivery(runtime.Operator),
		receipts: dependencies.Replays, replay: dependencies.Intents,
		store: dependencies.Store, queue: queue, policies: policies, admission: dependencies.Admission,
	}
	return nil
}

// HTTPGitDelivery exposes preview mutations only when their native worker is
// composed. The API description is identical regardless of Host setup.
func (runtime *Runtime) HTTPGitDelivery() handlers.GitDeliveryOperator {
	delivery := deliveryHTTP{GitDeliveryOperator: runtime.Operator, group: runtime.groupHTTP}
	if runtime.previewWorker != nil {
		delivery.preview = runtime.previewHTTP
	}
	return delivery
}

func (runtime *Runtime) runDeliveryWorkers(ctx context.Context) error {
	if runtime.previewWorker == nil {
		return runtime.Operator.Run(ctx, runtime.interval, runtime.logger)
	}
	workers, run := errgroup.WithContext(ctx)
	workers.Go(func() error { return runtime.Operator.Run(run, runtime.interval, runtime.logger) })
	workers.Go(func() error { return runtime.previewWorker.Run(run, runtime.interval, runtime.logger) })
	return workers.Wait()
}
