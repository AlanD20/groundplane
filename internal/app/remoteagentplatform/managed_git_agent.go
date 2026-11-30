package remoteagentplatform

import (
	"context"
	"crypto/tls"
	"errors"
	"net"

	"github.com/AlanD20/groundplane/internal/agent"
	"github.com/AlanD20/groundplane/internal/agent/remotefetchruntime"
	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/infra/remotetls"
	docker "github.com/moby/moby/client"
)

func configureManagedGitProof(cfg config.AgentConfig, agentClient *agent.Client) error {
	target, err := cfg.ManagedGit.Validate(cfg.Remote != nil)
	if err != nil {
		return err
	}
	ca := cfg.ManagedGit.CACertificate
	return agentClient.ConfigureManagedGitProof(
		func(ctx context.Context, selected tls.Certificate) (failure error) {
			if err := remotetls.PublishManagedGitSelector(ctx, agentprotocol.StatePath, ca, selected); err != nil {
				return err
			}
			engine, err := docker.New(docker.WithHost("unix:///var/run/docker.sock"))
			if err != nil {
				return err
			}
			defer func() { failure = errors.Join(failure, engine.Close()) }()
			return remotefetchruntime.ProveManagedGitEngine(
				ctx,
				engine,
				net.DefaultResolver,
				target,
			)
		},
	)
}
