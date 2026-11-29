// Package publicingressplatform composes opt-in Host ingress with native Task
// authority and the Agent's closed Docker runtime.
package publicingressplatform

import (
	"context"
	"log/slog"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/agent"
	"github.com/AlanD20/groundplane/internal/agent/ingressruntime"
	"github.com/AlanD20/groundplane/internal/app/remoteagentplatform"
	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/privateorigin"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/controller/publicingressauthority"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/controller/serviceread"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	originstorage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	runtime "github.com/AlanD20/groundplane/internal/infra/publicingress"
)

type Controller struct {
	Operator        handlers.PublicIngressOperator
	Work            *publicingressoperator.Work
	OriginSource    privateorigin.Source
	OriginReadiness releaseoperation.RemoteOriginReadiness
	MoveIngress     *publicingress.Service
	MoveSource      privateorigin.MoveSource
	edgeHostID      string
}

func (controller Controller) WithServiceMove(options handlers.Options, remote remoteagentplatform.ControllerServices,
	reader *serviceread.Reader, releases *releaseoperation.Service,
) handlers.Options {
	if controller.MoveSource != nil && remote.OriginInputs != nil {
		reader.ConfigureMoveReview(controller.edgeHostID, releases)
		options.ServiceMoveReviews = reader
		options.ServiceMoves = releases
	}
	return options
}

func (controller Controller) RemoteDeployServices(releases *releaseoperation.Service, volumeRoot string,
) remoteagentplatform.DeployServices {
	return remoteagentplatform.DeployServices{
		Releases: releases, VolumeRoot: volumeRoot, Source: controller.OriginSource,
		Readiness: controller.OriginReadiness, MoveIngress: controller.MoveIngress,
	}
}

func NewController(
	cfg *config.PublicIngressConfig,
	store keyvalue.Store,
	ledger *etcd.ReleaseLedger,
	submitter *acceptedaction.Submitter,
	replays *etcd.IdempotencyRepository,
	intents *idempotency.Coordinator,
	logger *slog.Logger,
	observer publicingressauthority.OriginProxyObserver,
) (Controller, error) {
	if cfg == nil {
		return Controller{}, nil
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		return Controller{}, err
	}
	local, err := runtime.NewLocal(*cfg, runner.New(logger))
	if err != nil {
		return Controller{}, err
	}
	authority := publicingressauthority.New(store, ledger, local)
	service := publicingress.New(storage.NewRepository(store), authority)
	var originSource privateorigin.Source
	var originReadiness releaseoperation.RemoteOriginReadiness
	var moveSource privateorigin.MoveSource
	if cfg.PrivateEdge != nil {
		listener := netip.AddrPortFrom(cfg.Relay.Gateway, ingressexecution.PrivateRelayPort)
		if err := authority.ConfigurePrivateRelay(listener, observer); err != nil {
			return Controller{}, err
		}
		source, err := publicingressauthority.NewOriginAuthority(store, ledger, observer)
		if err != nil {
			return Controller{}, err
		}
		originSource = source
		moveSource = source
		service.ConfigureMoveCutover(source.CaptureMoveEdge)
		service.ConfigureMoveObservations(local)
		originReadiness = func(ctx context.Context, peer originstorage.Peer) error {
			if err := peer.Validate(); err != nil {
				return err
			}
			return local.ObservePrivateOriginReadiness(ctx, runtime.PrivateRelayPeer{
				Address: peer.Address.Addr(), DNSName: peer.DNSName, SPKIHash: peer.SPKI,
			})
		}
	}
	operator, err := publicingressoperator.New(service, authority, submitter, replays, intents)
	if err != nil {
		return Controller{}, err
	}
	work, err := publicingressoperator.NewWork(operator, queue)
	if err != nil {
		return Controller{}, err
	}
	if originSource != nil {
		work.ConfigureMovePromotion(ledger.PrepareMovePromotion)
	}
	return Controller{
		Operator:        operator,
		Work:            work,
		OriginSource:    originSource,
		OriginReadiness: originReadiness,
		MoveIngress:     service,
		MoveSource:      moveSource,
		edgeHostID:      cfg.HostID,
	}, nil
}

func ConfigureAgent(ctx context.Context, configPath string, local bool, client *agent.Client,
	journal *agentworkjournal.Journal, logger *slog.Logger,
) error {
	if !local {
		return nil
	}
	if configPath == agentprotocol.RuntimeConfigPath {
		configPath = runtime.AgentCompanionBase
	}
	cfg, err := config.LoadPublicIngress(ctx, configPath)
	if err != nil || cfg == nil {
		return err
	}
	host, err := runtime.NewLocal(*cfg, runner.New(logger))
	if err != nil {
		return err
	}
	executor, err := ingressruntime.NewExecutor(journal, host)
	if err != nil {
		return err
	}
	return client.ConfigurePublicIngress(executor)
}
