package composehelper

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestManagedProvisionCleanupValidatesBothAndRemovesProxyFirst(t *testing.T) {
	now := time.Now().UTC()
	from, until := now.Add(-2*time.Minute), now.Add(-time.Minute)
	created, started := from.Add(5*time.Second), from.Add(20*time.Second)
	proxyID, primaryID, otherID := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	consumerID, upstreamID := strings.Repeat("d", 64), strings.Repeat("e", 64)
	const consumer, upstream = "consumer-bridge", "upstream-bridge"
	proxyIP := netip.MustParseAddr("172.29.2.3")
	spec := managedPostgresDormantSpec{
		plan:  backingprovision.ManagedPostgresProvision{ProxyIP: proxyIP},
		proxy: &agentpb.ComposeService{ComposeName: "proxy"}, primary: &agentpb.ComposeService{ComposeName: "primary"},
		consumer: ensuredNetwork{Name: consumer}, upstream: ensuredNetwork{Name: upstream},
	}
	networks := map[string]string{consumer: consumerID, upstream: upstreamID}
	for _, test := range []struct {
		name                string
		primaryAfterWindow  bool
		substituteProxy     bool
		afterObservePresent bool
		wantEffects         []string
	}{
		{name: "lost responses reconcile exact removal", wantEffects: []string{"stop proxy", "remove proxy", "remove primary"}},
		{name: "primary outside pending create window stops all cleanup", primaryAfterWindow: true},
		{name: "different proxy after preflight stops all cleanup", substituteProxy: true},
		{name: "failed remove leaves task unresolved", afterObservePresent: true, wantEffects: []string{"stop proxy", "remove proxy"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			objects := map[string]managedProvisionContainer{
				"proxy": {Created: created, dormantPostgresContainer: dormantPostgresContainer{ID: proxyID,
					State:   &dormantPostgresState{Status: "running", Running: true, StartedAt: started, PID: 50},
					Network: upstream, SandboxID: strings.Repeat("1", 64), Networks: map[string]*dormantPostgresEndpoint{
						upstream: {
							NetworkID:  upstreamID,
							EndpointID: strings.Repeat("2", 64),
							IPAddress:  proxyIP.String(),
						},
						consumer: {NetworkID: consumerID, EndpointID: strings.Repeat("3", 64), IPAddress: "172.29.5.4"},
					},
				}},
				"primary": {Created: created, dormantPostgresContainer: dormantPostgresContainer{ID: primaryID,
					State: &dormantPostgresState{Status: "created"}, Network: upstream}},
			}
			if test.primaryAfterWindow {
				candidate := objects["primary"]
				candidate.Created = until.Add(time.Second)
				objects["primary"] = candidate
			}
			targets := []managedProvisionCleanupTarget{
				{
					service:      spec.proxy,
					id:           proxyID,
					createFrom:   from,
					createUntil:  until,
					startFrom:    from,
					startUntil:   until,
					exactStarted: started,
				},
				managedProvisionCleanupAuthority(spec.primary, backingprovision.ManagedPostgresProgress{
					Pending: &backingprovision.ManagedPostgresGrant{
						Stage:      backingprovision.ManagedPrimaryCreate,
						AdmittedAt: from,
					},
				}, backingprovision.ManagedPrimaryCreate, backingprovision.ManagedStartPrimary, until),
			}
			proxyReads := 0
			read := func(_ context.Context, target managedProvisionCleanupTarget) (managedProvisionContainer, error) {
				name := target.service.ComposeName
				current := objects[name]
				if current.ID == "" {
					return current, nil
				}
				if name == "proxy" {
					proxyReads++
					if proxyReads == 2 && test.substituteProxy {
						current.ID = otherID
					}
				}
				if !target.matches(current, spec, networks) {
					return managedProvisionContainer{}, invalidManagedPostgresProvisionCleanup()
				}
				return current, nil
			}
			var effects []string
			docker := runner.NewFake()
			docker.RunFunc = func(_ context.Context, cmd runner.RunCmdOpts) (runner.Result, error) {
				switch {
				case slices.Equal(cmd.Args, []string{"container", "stop", "--time", "30", "--", proxyID}):
					effects = append(effects, "stop proxy")
					proxy := objects["proxy"]
					proxy.State = &dormantPostgresState{Status: "exited", StartedAt: started, FinishedAt: now}
					proxy.SandboxID, proxy.Networks = "", nil
					objects["proxy"] = proxy
				case slices.Equal(cmd.Args, []string{"container", "rm", "--", proxyID}):
					effects = append(effects, "remove proxy")
					if !test.afterObservePresent {
						delete(objects, "proxy")
					}
				case slices.Equal(cmd.Args, []string{"container", "rm", "--", primaryID}):
					effects = append(effects, "remove primary")
					delete(objects, "primary")
				default:
					t.Fatalf("unexpected Docker effect: %v", cmd.Args)
				}
				return runner.Result{ExitCode: 1}, errors.New("injected lost daemon acknowledgement")
			}
			census := func(context.Context) error { return nil }
			err := cleanupManagedProvisionRuntimes(t.Context(), docker, targets, read, census)
			if !slices.Equal(effects, test.wantEffects) || (err != nil) !=
				(test.primaryAfterWindow || test.substituteProxy || test.afterObservePresent) {
				t.Fatalf("unexpected cleanup %v, %v", effects, err)
			}
			if err == nil {
				if err := cleanupManagedProvisionRuntimes(t.Context(), docker, targets, read, census); err != nil ||
					!slices.Equal(effects, test.wantEffects) {
					t.Fatalf("absence replay issued more effects: %v %v", effects, err)
				}
			}
		})
	}
}
