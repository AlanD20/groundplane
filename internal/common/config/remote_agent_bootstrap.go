package config

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/controllerendpoint"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/imageref"
)

// RemoteAgentBootstrapConfig is the opt-in registration-only HTTPS listener.
// Origin identifies the pinned installer endpoint. ControllerEndpoint and
// ControllerServerName identify the separate runtime mTLS endpoint.
type RemoteAgentBootstrapConfig struct {
	Listen                  string `yaml:"listen"`
	Origin                  string `yaml:"origin"`
	Certificate             string `yaml:"certificate"`
	PrivateKey              string `yaml:"private_key"`
	ControllerEndpoint      string `yaml:"controller_endpoint"`
	ControllerServerName    string `yaml:"controller_server_name"`
	ControllerCACertificate string `yaml:"controller_ca_certificate"`
	AgentImage              string `yaml:"agent_image"`
}

func LoadRemoteAgentBootstrap(ctx context.Context, primaryPath string, controller ControllerConfig) (
	*RemoteAgentBootstrapConfig, error,
) {
	var bootstrap *RemoteAgentBootstrapConfig
	if err := LoadCompanion(ctx, primaryPath, "remote-agent-bootstrap", &bootstrap); err != nil {
		return nil, err
	}
	if bootstrap == nil {
		return nil, nil
	}
	bound, err := bootstrap.ListenAddress()
	if err != nil {
		return nil, err
	}
	if _, err := bootstrap.OriginHostname(); err != nil {
		return nil, err
	}
	if controller.RemoteAgent == nil {
		return nil, fmt.Errorf("config: remote Agent bootstrap requires the remote Agent channel")
	}
	registry := netip.AddrPortFrom(imagefetch.RegistryAddress(controller.InternalAPI()), 5000)
	listeners := append(controller.HTTPAddresses(), registry.String(), controller.RemoteAgent.Listen,
		controller.Listen.ScopedRunnerHTTP, controller.Listen.ScopedRunnerRegistry, controller.Listen.GitHubWebhooks)
	for _, value := range listeners {
		other, err := netip.ParseAddrPort(value)
		if err == nil && other.Port() == bound.Port() &&
			(other.Addr().IsUnspecified() || other.Addr().Unmap() == bound.Addr()) {
			return nil, fmt.Errorf("config: remote Agent bootstrap listener conflicts with another Controller listener")
		}
	}
	return bootstrap, nil
}

func (config RemoteAgentBootstrapConfig) ListenAddress() (netip.AddrPort, error) {
	address, err := netip.ParseAddrPort(config.Listen)
	if err != nil || address.Port() == 0 || address.Addr().Zone() != "" || address.Addr().Is4In6() ||
		(!address.Addr().IsPrivate() && !address.Addr().IsLoopback() && !controllerendpoint.IsTailnet(address.Addr())) {
		return netip.AddrPort{}, fmt.Errorf(
			"config: remote Agent bootstrap requires a concrete private listen address and port",
		)
	}
	return address, nil
}

func (config RemoteAgentBootstrapConfig) OriginHostname() (string, error) {
	origin, err := url.Parse(config.Origin)
	if err != nil || origin.Scheme != "https" || origin.User != nil || origin.Opaque != "" ||
		origin.Path != "" || origin.RawPath != "" || origin.RawQuery != "" || origin.ForceQuery ||
		origin.Fragment != "" || origin.RawFragment != "" || origin.String() != config.Origin || strings.HasSuffix(origin.Host, ":") ||
		!bootstrapHostname(origin.Hostname()) || (origin.Port() != "" && !bootstrapPort(origin.Port())) {
		return "", fmt.Errorf("config: remote Agent bootstrap requires an exact HTTPS origin")
	}
	host, port, err := net.SplitHostPort(config.ControllerEndpoint)
	if err != nil || !bootstrapHostname(host) || !bootstrapPort(port) ||
		!bootstrapHostname(config.ControllerServerName) ||
		!absoluteCertificatePaths(config.Certificate, config.PrivateKey, config.ControllerCACertificate) ||
		config.Certificate == config.PrivateKey ||
		config.ControllerCACertificate == config.PrivateKey ||
		!imageref.IsDigestPinned(config.AgentImage) {
		return "", fmt.Errorf(
			"config: remote Agent bootstrap requires runtime TLS settings and a digest-pinned Agent image",
		)
	}
	return origin.Hostname(), nil
}

func bootstrapHostname(host string) bool {
	if ip, err := netip.ParseAddr(host); err == nil && (ip.Zone() != "" || ip.Is4In6()) {
		return false
	}
	return remoteHostname(host)
}

func bootstrapPort(port string) bool {
	number, err := strconv.ParseUint(port, 10, 16)
	return err == nil && number > 0 && strconv.FormatUint(number, 10) == port
}
