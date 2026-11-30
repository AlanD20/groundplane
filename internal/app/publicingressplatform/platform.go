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
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/blueprintrelease"
	"github.com/AlanD20/groundplane/internal/controller/componentrender"
	"github.com/AlanD20/groundplane/internal/controller/gitreleaserestoration"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/privateorigin"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/controller/publicingressauthority"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/controller/serviceread"
	"github.com/AlanD20/groundplane/internal/controller/taskplanning"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/executiondiagnostics"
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
	GitRefreshInput *gitEdgeInputs
	GitRestoreStart gitreleaserestoration.EdgeStartProof
	gitRefresh      releaseoperation.GitRefreshCapture
	edgeHostID      string
	RemoteReady     func(context.Context, workexecution.Identity) error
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
		GitRefresh: controller.gitRefresh,
	}
}

func NewController(
	policies config.ControllerPublicIngress,
	catalog []componentrender.EnvironmentComponentRegistration,
	store keyvalue.Store,
	ledger *etcd.ReleaseLedger,
	submitter *acceptedaction.Submitter,
	replays *etcd.IdempotencyRepository,
	intents *idempotency.Coordinator,
	logger *slog.Logger,
	observer ingressAgentObserver,
	releaseStarts *blueprintrelease.Service,
	gitForward blueprintrelease.GitForwardAuthority,
) (Controller, error) {
	cfg := policies.Local
	var local *runtime.Local
	var network publicingressauthority.NetworkEvidence
	var edgeHostID string
	if cfg != nil {
		var err error
		local, err = runtime.NewLocal(*cfg, runner.New(logger))
		if err != nil {
			return Controller{}, err
		}
		network, edgeHostID = local, cfg.HostID
	}
	repository := storage.NewRepository(store)
	authority := publicingressauthority.New(store, ledger, network)
	if cfg != nil || len(policies.Remote.Hosts()) > 0 {
		projector, err := taskplanning.NewRouteProviderCatalog(catalog)
		if err != nil {
			return Controller{}, err
		}
		if err := authority.ConfigureEnvironmentRouter(projector); err != nil {
			return Controller{}, err
		}
	}
	remoteCapture, remoteReady, err := newRemoteHostCapture(policies.Remote, authority, observer, repository)
	if err != nil || cfg == nil && remoteCapture == nil {
		return Controller{}, err
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		return Controller{}, err
	}
	hosts := hostIngressAuthority{Authority: authority, remote: remoteCapture}
	service := publicingress.New(repository, hosts)
	var originSource privateorigin.Source
	var originReadiness releaseoperation.RemoteOriginReadiness
	var moveSource privateorigin.MoveSource
	var gitRefresh releaseoperation.GitRefreshCapture
	var gitRefreshInput *publicingressoperator.GitRefreshInputs
	var gitPruneInput *publicingressoperator.GitRefreshPruneInputs
	if cfg != nil && cfg.PrivateEdge != nil {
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
		gitRefresh = func(ctx context.Context, request publicingressauthority.GitRefreshSourceRequest) (
			publicingressauthority.GitRefreshSource, error,
		) {
			return authority.CaptureGitRefreshSource(ctx, request, local)
		}
		gitRefreshInput, err = newGitRefreshInputs(queue, ledger, store, authority, local, gitForward)
		if err != nil {
			return Controller{}, err
		}
		gitPruneInput, err = publicingressoperator.NewGitRefreshPruneInputs(
			queue, ledger, store, local, ledger.GitRefreshPrunePredecessorConditions,
		)
		if err != nil {
			return Controller{}, err
		}
		originReadiness = func(ctx context.Context, peer originstorage.Peer) error {
			if err := peer.Validate(); err != nil {
				return err
			}
			return local.ObservePrivateOriginReadiness(ctx, runtime.PrivateRelayPeer{
				Address: peer.Address.Addr(), DNSName: peer.DNSName, SPKIHash: peer.SPKI,
			})
		}
	}
	operator, err := publicingressoperator.New(service, hosts, submitter, replays, intents)
	if err != nil {
		return Controller{}, err
	}
	diagnostics, err := executiondiagnostics.New(store, queue)
	if err != nil {
		return Controller{}, err
	}
	work, err := publicingressoperator.NewWork(operator, queue, diagnostics)
	if err != nil {
		return Controller{}, err
	}
	if remoteCapture != nil {
		work.ConfigureRemoteIngressStart(remoteCapture.CheckStart)
	}
	var gitRestoreStart gitreleaserestoration.EdgeStartProof
	var gitInputs *gitEdgeInputs
	if originSource != nil {
		work.ConfigureMovePromotion(ledger.PrepareMovePromotion)
		work.ConfigureGitRefreshInputs(gitRefreshInput)
		work.ConfigureGitRefreshPruneInputs(gitPruneInput)
		gitInputs = &gitEdgeInputs{queue: queue, refresh: gitRefreshInput, prune: gitPruneInput}
		work.ConfigureGitRefreshRestoreObserver(local)
		gitRestoreStart = func(ctx context.Context, view workqueue.ResumeView) ([]keyvalue.Condition, error) {
			return work.VerifyGitRestorationEdgeAtStart(ctx, view, local)
		}
		if releaseStarts != nil {
			releaseStarts.ConfigureGitEdgeProcess(local.ObservePrivateEdgeProcess)
			releaseStarts.ConfigureGitForwardAuthority(gitForward)
		}
	}
	return Controller{
		Operator:        operator,
		Work:            work,
		OriginSource:    originSource,
		OriginReadiness: originReadiness,
		MoveIngress:     service,
		MoveSource:      moveSource,
		GitRefreshInput: gitInputs,
		GitRestoreStart: gitRestoreStart,
		gitRefresh:      gitRefresh,
		edgeHostID:      edgeHostID,
		RemoteReady:     remoteReady,
	}, nil
}

func ConfigureAgent(ctx context.Context, configPath string, client *agent.Client,
	journal *agentworkjournal.Journal, logger *slog.Logger,
) error {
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
	if enrolled := client.PublicIngressEnrollment(); enrolled != (remotehost.Identity{}) {
		return configureRemoteAgent(configPath, cfg, enrolled, client, host, journal)
	}
	executor, err := ingressruntime.NewExecutor(journal, host)
	if err != nil {
		return err
	}
	return client.ConfigurePublicIngress(executor)
}
