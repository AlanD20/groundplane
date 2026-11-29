package remoteagentplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent"
	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/publicingress"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const PrivateIngressBootstrapArgument = "prepare-private-ingress-host"

// BootstrapPrivateIngress starts only the role explicitly opted into by this
// installation. Credentials and image references come from local Host policy.
func BootstrapPrivateIngress(ctx context.Context, configPath string) error {
	cfg := config.DefaultAgentConfig()
	if err := config.Load(ctx, configPath, &cfg); err != nil {
		return err
	}
	if err := config.LoadRemoteAgentCompanions(ctx, configPath, &cfg); err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	if cfg.Remote != nil {
		channel, err := AgentChannel(cfg)
		if err != nil {
			return err
		}
		certificate, err := agent.SelectedRemoteCertificate(
			channel.RenewStateDirectory,
			channel.Identity,
			channel.LoadCertificate,
		)
		if err != nil {
			return err
		}
		if err := agent.VerifyRemoteCredential(certificate, channel.EnrollmentAuthority, channel.Identity); err != nil {
			return err
		}
		host, err := privateOriginHost(ctx, cfg)
		if err != nil {
			return err
		}
		if host == nil {
			return errs.New(errs.KindStateConflict, "private origin is not approved for this Host")
		}
		return host.Bootstrap(ctx)
	}
	if configPath == agentprotocol.RuntimeConfigPath {
		configPath = publicingress.AgentCompanionBase
	}
	edge, err := config.LoadPublicIngress(ctx, configPath)
	if err != nil {
		return err
	}
	if edge == nil || edge.PrivateEdge == nil {
		return errs.New(errs.KindStateConflict, "private edge is not approved for this Host")
	}
	local, err := publicingress.NewLocal(*edge, runner.New(nil))
	if err != nil {
		return err
	}
	return local.BootstrapPrivateEdge(ctx)
}
