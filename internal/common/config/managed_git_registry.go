package config

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"syscall"

	"github.com/AlanD20/groundplane/internal/common/controllerendpoint"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"golang.org/x/sys/unix"
)

const managedGitRegistryPort = 5000

// ManagedGitRegistryConfig opts the Controller into an authenticated registry
// listener on an explicitly selected private interface.
type ManagedGitRegistryConfig struct {
	Listen      string `yaml:"listen"`
	Certificate string `yaml:"certificate"`
	PrivateKey  string `yaml:"private_key"`
}

// LoadManagedGitRegistry loads the protected optional companion. Legacy
// Controller configuration and the built-in bridge registry are unchanged.
func LoadManagedGitRegistry(ctx context.Context, primaryPath string, controller ControllerConfig,
	bootstrap *RemoteAgentBootstrapConfig,
) (*ManagedGitRegistryConfig, error) {
	var registry *ManagedGitRegistryConfig
	found, err := loadCompanion(ctx, primaryPath, "managed-git-registry", &registry, openProtectedCompanion)
	if err != nil || !found {
		return nil, err
	}
	if registry == nil {
		return nil, fmt.Errorf("config: managed Git registry companion is empty")
	}
	if err := registry.ValidateFor(controller, bootstrap); err != nil {
		return nil, err
	}
	return registry, nil
}

func (registry ManagedGitRegistryConfig) ListenAddress() (netip.AddrPort, error) {
	address, err := netip.ParseAddrPort(registry.Listen)
	if err != nil || !address.Addr().Is4() || address.Port() != managedGitRegistryPort ||
		address.String() != registry.Listen ||
		(!address.Addr().IsPrivate() && !controllerendpoint.IsTailnet(address.Addr())) {
		return netip.AddrPort{}, fmt.Errorf(
			"config: managed Git registry requires an exact private IPv4 address on TCP 5000",
		)
	}
	return address, nil
}

// ValidateFor checks the captured opt-in against another Controller startup
// configuration without re-opening the companion file.
func (registry ManagedGitRegistryConfig) ValidateFor(
	controller ControllerConfig,
	bootstrap *RemoteAgentBootstrapConfig,
) error {
	bound, err := registry.ListenAddress()
	if err != nil {
		return err
	}
	if !absoluteCertificatePaths(registry.Certificate, registry.PrivateKey) ||
		registry.Certificate == registry.PrivateKey {
		return fmt.Errorf(
			"config: managed Git registry requires distinct absolute TLS certificate and private key paths",
		)
	}
	if controller.RemoteAgent == nil {
		return fmt.Errorf("config: managed Git registry requires the remote Agent channel")
	}
	bridgeRegistry := netip.AddrPortFrom(imagefetch.RegistryAddress(controller.InternalAPI()), managedGitRegistryPort)
	listeners := append(controller.HTTPAddresses(), bridgeRegistry.String(), controller.RemoteAgent.Listen,
		controller.Listen.ScopedRunnerHTTP, controller.Listen.ScopedRunnerRegistry, controller.Listen.GitHubWebhooks)
	if bootstrap != nil {
		listeners = append(listeners, bootstrap.Listen)
	}
	for _, value := range listeners {
		other, err := netip.ParseAddrPort(value)
		if err == nil && other.Port() == bound.Port() &&
			(other.Addr().IsUnspecified() || other.Addr().Unmap() == bound.Addr()) {
			return fmt.Errorf("config: managed Git registry listener conflicts with another Controller listener")
		}
	}
	return nil
}

func openProtectedCompanion(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || !ok || owner.Uid != uint32(os.Geteuid()) {
		_ = file.Close()
		return nil, fmt.Errorf("companion must be a private regular file owned by the Controller user")
	}
	return file, nil
}
