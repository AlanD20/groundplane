package remoteagentplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/config"
)

func LoadControllerCompanions(
	ctx context.Context, path string, cfg *config.ControllerConfig,
) (*config.RemoteAgentBootstrapConfig, *config.ManagedGitRegistryConfig, error) {
	enrollmentPath, err := config.RemoteAgentCompanionPath(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	if err := config.LoadCompanion(ctx, enrollmentPath, "remote-agent", &cfg.RemoteAgent); err != nil {
		return nil, nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, nil, err
	}
	bootstrap, err := config.LoadRemoteAgentBootstrap(ctx, enrollmentPath, *cfg)
	if err != nil {
		return nil, nil, err
	}
	registry, err := config.LoadManagedGitRegistry(ctx, path, *cfg, bootstrap)
	return bootstrap, registry, err
}

func ValidateControllerConfigEdit(
	candidate, installed config.ControllerConfig,
	bootstrap *config.RemoteAgentBootstrapConfig,
	registry *config.ManagedGitRegistryConfig,
) error {
	candidate.RemoteAgent = installed.RemoteAgent
	candidate.Listen.ScopedRunnerHTTP = installed.Listen.ScopedRunnerHTTP
	candidate.Listen.ScopedRunnerRegistry = installed.Listen.ScopedRunnerRegistry
	candidate.Listen.GitHubWebhooks = installed.Listen.GitHubWebhooks
	if registry != nil {
		if err := registry.ValidateFor(candidate, bootstrap); err != nil {
			return err
		}
	}
	return candidate.Validate()
}
