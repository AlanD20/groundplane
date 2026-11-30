package remotefetchruntime

import (
	"context"
	"net/netip"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/registry"
	"github.com/moby/moby/api/types/system"
	docker "github.com/moby/moby/client"
)

// RUN-13 and IMG-01. An exact private Engine gateway is required before a managed
// image Fetch can be advertised, with no credentials on the probe request.
func TestManagedGitEngineRequiresExactSecureRegistry(t *testing.T) {
	defaultTarget := netip.MustParseAddr("10.20.30.40")
	for _, test := range []struct {
		name      string
		gateway   string
		configure func(*probeFixture)
		wantLogin bool
		wantReady bool
	}{
		{name: "successful exact Engine route", wantLogin: true, wantReady: true},
		{name: "exact Tailnet gateway", gateway: "100.70.0.9", wantLogin: true, wantReady: true},
		{name: "public gateway", gateway: "8.8.8.8"},
		{name: "IPv6 gateway", gateway: "fd00::2"},
		{name: "unexpected DNS target", configure: func(f *probeFixture) {
			f.dns = append(f.dns, netip.MustParseAddr("10.20.30.41"))
		}},
		{name: "insecure registry name", configure: func(f *probeFixture) {
			f.info.RegistryConfig.IndexConfigs = map[string]*registry.IndexInfo{imagefetch.RegistryAuthority: {}}
		}},
		{name: "insecure registry CIDR", configure: func(f *probeFixture) {
			f.info.RegistryConfig.InsecureRegistryCIDRs = []netip.Prefix{netip.MustParsePrefix("10.20.30.0/24")}
		}},
		{name: "rootless Engine", configure: func(f *probeFixture) {
			f.info.SecurityOptions = []string{"name=rootless"}
		}},
		{name: "HTTPS proxy", configure: func(f *probeFixture) {
			f.info.HTTPSProxy = "http://proxy.example:8080"
		}},
		{name: "exact HTTPS bypass", configure: func(f *probeFixture) {
			f.info.HTTPSProxy, f.info.NoProxy = "http://proxy.example:8080", imagefetch.RegistryAuthority
		}, wantLogin: true, wantReady: true},
		{name: "gateway probe fails", configure: func(f *probeFixture) {
			f.loginFailure = errs.New(errs.KindRequestUnavailable, "test confidential upstream detail")
		}, wantLogin: true},
		{name: "gateway issues a token", configure: func(f *probeFixture) {
			f.reply.IdentityToken = "unexpected"
		}, wantLogin: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			target := defaultTarget
			if test.gateway != "" {
				target = netip.MustParseAddr(test.gateway)
			}
			fixture := &probeFixture{
				info:  system.Info{RegistryConfig: &registry.ServiceConfig{}},
				dns:   []netip.Addr{target},
				reply: registry.AuthResponse{Status: "Login Succeeded"},
			}
			if test.configure != nil {
				test.configure(fixture)
			}
			err := ProveManagedGitEngine(t.Context(), fixture, fixture, target)
			if (err == nil) != test.wantReady || fixture.called != test.wantLogin ||
				(test.wantLogin && fixture.options != (docker.RegistryLoginOptions{
					ServerAddress: "https://" + imagefetch.RegistryAuthority,
				})) {
				t.Fatalf(
					"proof result %v, Engine login called %v and exact options supplied %v",
					err,
					fixture.called,
					fixture.options == (docker.RegistryLoginOptions{ServerAddress: "https://" + imagefetch.RegistryAuthority}),
				)
			}
		})
	}
}

type probeFixture struct {
	info         system.Info
	dns          []netip.Addr
	reply        registry.AuthResponse
	options      docker.RegistryLoginOptions
	loginFailure error
	called       bool
}

func (f *probeFixture) LookupNetIP(_ context.Context, network, name string) ([]netip.Addr, error) {
	if network != "ip" || name != imagefetch.RegistryHostname {
		return nil, errs.New(errs.KindValidationFailed, "fixture received a different name")
	}
	return f.dns, nil
}

func (f *probeFixture) Info(context.Context, docker.InfoOptions) (docker.SystemInfoResult, error) {
	return docker.SystemInfoResult{Info: f.info}, nil
}

func (f *probeFixture) RegistryLogin(
	_ context.Context,
	options docker.RegistryLoginOptions,
) (docker.RegistryLoginResult, error) {
	f.called, f.options = true, options
	return docker.RegistryLoginResult{Auth: f.reply}, f.loginFailure
}
