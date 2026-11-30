package config

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/controllerendpoint"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const agentManagedGitCA = "/run/groundplane/remote-agent/remote-git-registry-ca.pem"

// AgentManagedGitConfig is the installed, opt-in companion for the remote Engine.
type AgentManagedGitConfig struct {
	GatewayAddress string `yaml:"gateway_address"`
	CACertificate  string `yaml:"ca_certificate"`
}

func (c *AgentConfig) loadManagedGitCompanion(ctx context.Context, primaryPath string) error {
	found, err := loadCompanion(ctx, primaryPath, "remote-git-registry", &c.ManagedGit, openProtectedCompanion)
	if err != nil || !found {
		return err
	}
	if c.ManagedGit == nil {
		return errs.New(errs.KindValidationFailed, "managed Git Agent companion is empty")
	}
	return nil
}

func (c AgentManagedGitConfig) Validate(enrolled bool) (netip.Addr, error) {
	address, err := netip.ParseAddr(c.GatewayAddress)
	if !enrolled || err != nil || !address.Is4() || (!address.IsPrivate() && !controllerendpoint.IsTailnet(address)) ||
		address.String() != c.GatewayAddress ||
		c.CACertificate != agentManagedGitCA {
		return netip.Addr{}, errs.New(
			errs.KindValidationFailed,
			"managed Git Fetch requires an enrolled Agent, canonical private gateway address and installed registry CA",
		)
	}
	return address, nil
}
