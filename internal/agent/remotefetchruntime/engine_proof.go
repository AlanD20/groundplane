package remotefetchruntime

import (
	"context"
	"net/netip"
	"net/url"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/controllerendpoint"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/system"
	docker "github.com/moby/moby/client"
	"golang.org/x/net/http/httpproxy"
)

type engineRegistryProbe interface {
	Info(context.Context, docker.InfoOptions) (docker.SystemInfoResult, error)
	RegistryLogin(context.Context, docker.RegistryLoginOptions) (docker.RegistryLoginResult, error)
}

type registryResolver interface {
	LookupNetIP(context.Context, string, string) ([]netip.Addr, error)
}

// ProveManagedGitEngine uses the destination daemon's trust and client TLS
// state. No registry credentials, image download, or mutations are part of the check.
func ProveManagedGitEngine(
	ctx context.Context,
	engine engineRegistryProbe,
	resolver registryResolver,
	target netip.Addr,
) error {
	if !target.Is4() || (!target.IsPrivate() && !controllerendpoint.IsTailnet(target)) {
		return unavailableManagedGitEngine()
	}
	info, err := engine.Info(ctx, docker.InfoOptions{})
	if err != nil || !secureRegistryRoute(info.Info, target) {
		return unavailableManagedGitEngine()
	}
	answers, err := resolver.LookupNetIP(ctx, "ip", imagefetch.RegistryHostname)
	if err != nil || len(answers) == 0 {
		return unavailableManagedGitEngine()
	}
	for _, address := range answers {
		if address.Unmap() != target {
			return unavailableManagedGitEngine()
		}
	}
	result, err := engine.RegistryLogin(ctx, docker.RegistryLoginOptions{
		ServerAddress: "https://" + imagefetch.RegistryAuthority,
	})
	if err != nil || result.Auth.Status != "Login Succeeded" || result.Auth.IdentityToken != "" {
		return unavailableManagedGitEngine()
	}
	return nil
}

func secureRegistryRoute(info system.Info, target netip.Addr) bool {
	if info.RegistryConfig == nil {
		return false
	}
	for _, option := range info.SecurityOptions {
		if option == "name=rootless" || strings.HasPrefix(option, "name=rootless,") {
			return false
		}
	}
	for _, name := range [...]string{imagefetch.RegistryHostname, imagefetch.RegistryAuthority} {
		if index, configured := info.RegistryConfig.IndexConfigs[name]; configured &&
			(index == nil || !index.Secure) {
			return false
		}
	}
	for _, prefix := range info.RegistryConfig.InsecureRegistryCIDRs {
		if !prefix.IsValid() || prefix.Contains(target) ||
			(target.Is4() && prefix.Contains(netip.AddrFrom16(target.As16()))) {
			return false
		}
	}
	proxy := httpproxy.Config{
		HTTPProxy:  info.HTTPProxy,
		HTTPSProxy: info.HTTPSProxy,
		NoProxy:    info.NoProxy,
	}
	selected, err := proxy.ProxyFunc()(
		&url.URL{Scheme: "https", Host: imagefetch.RegistryAuthority},
	)
	return err == nil && selected == nil
}

func unavailableManagedGitEngine() error {
	return errs.New(
		errs.KindRequestUnavailable,
		"managed Git gateway TLS is unavailable from the destination Docker Engine",
	)
}
