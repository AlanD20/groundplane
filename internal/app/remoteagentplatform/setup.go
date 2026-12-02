package remoteagentplatform

import (
	"context"
	"log/slog"

	"github.com/AlanD20/groundplane/internal/common/config"
	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/agentimagemetadata"
	"github.com/AlanD20/groundplane/internal/infra/controllerrelease"
	"github.com/AlanD20/groundplane/internal/infra/remoteagentsetup"
	"github.com/AlanD20/groundplane/internal/infra/systemd"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type SetupOperator struct{ setup remoteagentsetup.Setup }

type agentReleaseResolver interface {
	ResolveAgentRelease(context.Context, string) (string, error)
}

func (operator SetupOperator) WithReleases(releases agentReleaseResolver) SetupOperator {
	operator.setup.ResolveRelease = releases.ResolveAgentRelease
	return operator
}

func (operator SetupOperator) Status(ctx context.Context) (api.RemoteAgentSetupStatus, error) {
	status, err := operator.setup.Status(ctx)
	if err == nil && status.AgentRelease == "" && status.AgentImage != "" {
		status.AgentRelease = agentimagemetadata.ConfiguredAgentRelease(ctx, status.AgentImage)
	}
	return api.RemoteAgentSetupStatus(status), err
}

func (operator SetupOperator) requireReady(ctx context.Context) error {
	status, err := operator.setup.Status(ctx)
	if err != nil {
		return err
	}
	if status.State != "ready" {
		return errs.New(errs.KindRequestUnavailable, "Remote Agent registration is waiting for setup to finish")
	}
	return nil
}

func (operator SetupOperator) Enable(
	ctx context.Context,
	request api.RemoteAgentSetupRequest,
	key string,
) (api.RemoteAgentSetupStatus, error) {
	status, err := operator.setup.Enable(ctx, remoteagentsetup.Request{
		ListenAddress: request.ListenAddress, ServerName: request.ServerName,
		AgentImage: request.AgentImage, AgentRelease: request.AgentRelease,
	}, key)
	return api.RemoteAgentSetupStatus(status), err
}

func NewSetupOperator(
	path string,
	cfg config.ControllerConfig,
	bootstrap *config.RemoteAgentBootstrapConfig,
	logger *slog.Logger,
) SetupOperator {
	return SetupOperator{newRemoteAgentSetup(path, cfg, bootstrap, logger)}
}

func newRemoteAgentSetup(
	path string, cfg config.ControllerConfig, bootstrap *config.RemoteAgentBootstrapConfig, logger *slog.Logger,
) remoteagentsetup.Setup {
	setup := remoteagentsetup.Setup{Path: path, Config: cfg, Bootstrap: bootstrap, BeforeRestart: requireSetupRestart}
	if path == upgrade.ControllerConfigFile {
		setup.Native, _ = systemd.NewControllerUpgrade(runner.New(logger))
	}
	return setup
}

func RunSetupWorker(ctx context.Context, id string) error {
	cfg, _, err := config.LoadControllerDocument(ctx, upgrade.ControllerConfigFile)
	if err != nil {
		return err
	}
	return newRemoteAgentSetup(upgrade.ControllerConfigFile, cfg, nil, slog.Default()).Activate(ctx, id)
}

func requireSetupRestart(ctx context.Context, reserve func() error) error {
	store, available, err := controllerrelease.OpenOptional(ctx)
	if err != nil {
		return err
	}
	if !available {
		return errs.New(errs.KindRequestUnavailable, "Setup requires the native Controller installation")
	}
	defer store.Close()
	return store.GuardRemoteAgentSetup(ctx, reserve)
}
