package publicingress

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestDockerOwnerStopsAndStartsOnlySameUnchangedContainer(t *testing.T) {
	identity := DockerIdentity{
		RuntimeID: strings.Repeat("a", 64), ImageID: "sha256:" + strings.Repeat("b", 64),
		HostID: ids.New(ids.KindHost), NetworkID: strings.Repeat("c", 64),
		StateDirectory: "/var/lib/groundplane/agent/public-ingress/test", CertVolume: "gp-public-ingress-test-tls",
		Listeners: []netip.AddrPort{
			netip.MustParseAddrPort("192.0.2.30:80"), netip.MustParseAddrPort("192.0.2.30:443"),
		},
		EdgeAddress: netip.MustParseAddr("172.30.0.2"),
	}
	running, drifted := true, false
	starts := 0
	fake := runner.NewFake()
	fake.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
		switch {
		case slices.Equal(options.Args[:min(3, len(options.Args))], []string{"container", "inspect", "--format"}):
			observed := identity
			if drifted {
				observed.CertVolume += "-other"
			}
			return runner.Result{Stdout: dockerOwnerObservation(t, observed, running)}, nil
		case slices.Equal(options.Args, []string{"container", "stop", "--time", "10", identity.RuntimeID}):
			running = false
			return runner.Result{}, nil
		case slices.Equal(options.Args, []string{"container", "start", identity.RuntimeID}):
			starts++
			running = true
			return runner.Result{}, nil
		default:
			t.Fatalf("unexpected Docker command: %v", options.Args)
			return runner.Result{}, nil
		}
	}
	owner, err := NewDockerOwner(fake, identity, func(context.Context, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.Stop(t.Context(), identity.RuntimeID); err != nil {
		t.Fatal(err)
	}
	if err := owner.Start(t.Context(), identity.RuntimeID); err != nil {
		t.Fatal(err)
	}
	if !running {
		t.Fatal("same container was not restarted")
	}
	if err := owner.Stop(t.Context(), identity.RuntimeID); err != nil {
		t.Fatal(err)
	}
	drifted = true
	if err := owner.Start(t.Context(), identity.RuntimeID); err == nil || starts != 1 || running {
		t.Fatal("drifted certificate mount was started")
	}
	for _, call := range fake.RecordedCalls() {
		if slices.Contains(call.Args, "rm") || slices.Contains(call.Args, "restart") {
			t.Fatalf("listener control used destructive or ambiguous Docker action: %v", call.Args)
		}
	}
}

func dockerOwnerObservation(t *testing.T, identity DockerIdentity, running bool) []byte {
	t.Helper()
	status := "exited"
	if running {
		status = "running"
	}
	ports := map[string]any{
		"80/tcp":  []any{map[string]any{"HostIp": "192.0.2.30", "HostPort": "80"}},
		"443/tcp": []any{map[string]any{"HostIp": "192.0.2.30", "HostPort": "443"}},
	}
	value := map[string]any{
		"id": identity.RuntimeID, "image": identity.ImageID, "status": status, "running": running,
		"paused": false, "restarting": false, "dead": false, "network_mode": identity.NetworkID,
		"privileged": false, "host_ports": ports, "live_ports": ports,
		"networks": map[string]any{"gp-edge": map[string]any{
			"NetworkID": identity.NetworkID, "IPAddress": identity.EdgeAddress.String(),
		}},
		"mounts": []any{
			map[string]any{"Type": "bind", "Source": identity.StateDirectory,
				"Destination": StartupMountTarget, "RW": false},
			map[string]any{
				"Type":        "volume",
				"Name":        identity.CertVolume,
				"Source":      "/var/lib/docker/volumes/certs/_data",
				"Destination": "/data",
				"RW":          true,
			},
		},
		"path": "caddy", "args": []string{"run", "--config", StartupMountTarget + "/" + StartupFilename},
		"role": RuntimeRole, "host": identity.HostID,
	}
	if !running {
		// Docker may omit live endpoint and port projections while a container
		// is stopped; the immutable host configuration remains authoritative.
		value["live_ports"] = nil
		value["networks"] = nil
	}
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
