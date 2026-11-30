package hostcommands

import (
	"context"
	"crypto/rand"
	"errors"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/config"
	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/controller/agentchannel/transport"
	"github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/localagent"
	agentruntime "github.com/AlanD20/groundplane/internal/controller/localagent/runtime"
	"github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/agentcredential"
	"github.com/AlanD20/groundplane/internal/infra/docker/agentcontainer"
	"github.com/AlanD20/groundplane/internal/infra/docker/etcdcontainer"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprovision"
	"github.com/AlanD20/groundplane/internal/infra/etcd/localagents"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func runEnvironmentMaintenance(
	ctx context.Context, plan upgrade.MaintenanceJournal, cfg config.ControllerConfig,
	recordAgent func(context.Context, upgrade.MaintenanceAgent) error,
) (result error) {
	storage, err := openMaintenanceStorage(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, storage.close()) }()
	catalogue, err := storage.work.MaintenanceCatalogue(ctx, plan)
	if err != nil {
		return err
	}
	work, err := environment.NewMaintenanceChannel(plan, storage.work, catalogue)
	if err != nil {
		return err
	}
	agents := storage.agents
	existing, err := agents.GetSingleton(ctx)
	if err != nil {
		return err
	}
	record := existing.Record
	defer clear(record.EncryptedToken)
	if record.ID != plan.ExpiredAssignment.Executor.AgentID || record.Phase != localagents.LocalAgentPhaseReady {
		return errs.New(errs.KindStateConflict, "maintenance local Agent differs from the captured executor")
	}
	container, err := agentcontainer.NewMaintenance(ctx, cfg.Storage.VolumeRoot)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, container.Close()) }()
	agent, err := container.InspectExisting(ctx, agentcontainer.Desired{
		AgentID: record.ID, Image: record.Image, Generation: strconv.FormatUint(record.Generation, 10),
	})
	if err != nil {
		return err
	}
	if err := materializeMaintenanceAgent(ctx, cfg, record); err != nil {
		return err
	}
	defer func() {
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 12*time.Second)
		defer cancel()
		result = errors.Join(result, agent.Stop(shutdown))
	}()
	return serveEnvironmentMaintenance(ctx, work, agents, func(ctx context.Context) error {
		if err := recordAgent(ctx, agent.Receipt()); err != nil {
			return err
		}
		return agent.Start(ctx)
	})
}

type maintenanceStorage struct {
	work   *environment.Work
	queue  *workqueue.Repository
	agents *agentregistration.Repository
	close  func() error
}

func openMaintenanceStorage(ctx context.Context, cfg config.ControllerConfig) (_ maintenanceStorage, result error) {
	store, err := etcd.New(
		ctx,
		etcdcontainer.Endpoints(),
		cfg.Etcd.KeyPrefix,
		cfg.Maintenance,
		etcdcontainer.DataDirectory,
	)
	if err != nil {
		return maintenanceStorage{}, err
	}
	defer func() {
		if result != nil {
			result = errors.Join(result, store.Close())
		}
	}()
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		return maintenanceStorage{}, err
	}
	if err := queue.RequireInstalledSchema(ctx); err != nil {
		return maintenanceStorage{}, err
	}
	records, err := environmentprovision.NewRepository(store)
	if err != nil {
		return maintenanceStorage{}, err
	}
	tasks, err := etcd.NewTaskRepository(store)
	if err != nil {
		return maintenanceStorage{}, err
	}
	ledger, err := etcd.NewReleaseLedger(store, tasks)
	if err != nil {
		return maintenanceStorage{}, err
	}
	work, err := environment.NewWork(records, queue, ledger)
	if err != nil {
		return maintenanceStorage{}, err
	}
	agents, err := agentregistration.NewRepository(store)
	if err != nil {
		return maintenanceStorage{}, err
	}
	return maintenanceStorage{work: work, queue: queue, agents: agents, close: store.Close}, nil
}

func materializeMaintenanceAgent(
	ctx context.Context,
	cfg config.ControllerConfig,
	record localagents.LocalAgentRecord,
) error {
	controllerKey := &age.ControllerKey{Path: cfg.AgeKeyPath}
	if err := controllerKey.Load(ctx); err != nil {
		return err
	}
	cipher, err := agentruntime.NewCredentialCipher(controllerKey)
	if err != nil {
		return err
	}
	credentials, err := agentcredential.New(rand.Reader, cipher, cipher)
	if err != nil {
		return err
	}
	runtime, err := agentruntime.NewCredentials(credentials, cfg.Log, cfg.Storage.VolumeRoot)
	if err != nil {
		return err
	}
	return runtime.Materialize(ctx, localagent.RuntimeMaterial{
		AgentID: record.ID, Generation: record.Generation, Config: localagent.Config(record.Config),
		EncryptedToken: record.EncryptedToken,
	})
}

func serveEnvironmentMaintenance(
	ctx context.Context, work *environment.MaintenanceChannel, agents *agentregistration.Repository,
	startAgent func(context.Context) error,
) (result error) {
	auth, err := transport.NewAuthenticator(agents)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	ready, stopped := make(chan struct{}), make(chan error, 1)
	go func() {
		stopped <- transport.RunMaintenance(ctx, auth, agents, work, func() { close(ready) })
	}()
	defer func() {
		cancel()
		if stopped != nil {
			result = errors.Join(result, <-stopped)
		}
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-stopped:
		stopped = nil
		return maintenanceChannelStopped(err)
	case <-ready:
	}
	if err := startAgent(ctx); err != nil {
		return err
	}
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		complete, err := work.CleanupComplete(ctx)
		if complete || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-stopped:
			stopped = nil
			return maintenanceChannelStopped(err)
		case <-tick.C:
		}
	}
}

func maintenanceChannelStopped(err error) error {
	if err != nil {
		return err
	}
	return errs.New(errs.KindStateConflict, "maintenance Agent channel stopped before accepted cleanup")
}
