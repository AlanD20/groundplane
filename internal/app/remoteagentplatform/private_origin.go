package remoteagentplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent"
	"github.com/AlanD20/groundplane/internal/agent/ingressruntime"
	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/internal/infra/publicingress"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func ConfigureHostWork(ctx context.Context, cfg config.AgentConfig, client *agent.Client,
	journal *agentworkjournal.Journal,
) error {
	if err := configureImageFetch(cfg, client, journal); err != nil {
		return err
	}
	return configurePrivateOrigin(ctx, cfg, client, journal)
}

func configurePrivateOrigin(ctx context.Context, cfg config.AgentConfig, client *agent.Client,
	journal ingressruntime.PrivateOriginJournal,
) error {
	host, err := privateOriginHost(ctx, cfg)
	if err != nil || host == nil {
		return err
	}
	executor, err := ingressruntime.NewPrivateOriginExecutor(journal, host)
	if err != nil {
		return err
	}
	peer := host.PublicPeer()
	return client.ConfigurePrivateOrigin(executor, &agentpb.PrivateOriginPeer{
		Address: peer.Address.String(), DnsName: peer.DNSName, Spki: peer.SPKI[:],
	}, peer.ExpiresAt)
}

func privateOriginHost(ctx context.Context, cfg config.AgentConfig) (*publicingress.PrivateOriginHost, error) {
	if cfg.PrivateOrigin == nil {
		return nil, nil
	}
	if cfg.Remote == nil {
		return nil, errs.New(errs.KindValidationFailed, "private origin requires a Remote Agent")
	}
	return publicingress.OpenPrivateOriginHost(
		ctx,
		cfg.Remote.HostID,
		cfg.PrivateOrigin.Image,
		cfg.PrivateOrigin.DNSName,
	)
}
