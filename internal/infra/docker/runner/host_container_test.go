package runner

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// RUN-08: Docker 29 can report a container as running after deleting its
// network endpoint. Readiness must require the dedicated bridge's exact
// endpoint and fixed address instead of trusting the process state alone.
func TestInspectRunnerEndpointRequiresOwnedEndpointAndAddress(t *testing.T) {
	plan := validRuntimePlan(t)
	address := plan.Network.RunnerAddress
	otherAddress := address.Next()
	prefix := netip.PrefixFrom(address, plan.Network.Subnet.Bits())
	otherPrefix := netip.PrefixFrom(otherAddress, plan.Network.Subnet.Bits())
	for _, scenario := range []struct {
		name               string
		containerAttached  bool
		containerAddress   netip.Addr
		bridgeAttached     bool
		bridgeEndpointID   string
		bridgeAddress      netip.Prefix
		wantNetworkInspect bool
		wantKind           errs.Kind
	}{
		{
			name: "owned endpoint", containerAttached: true, containerAddress: address,
			bridgeAttached: true, bridgeEndpointID: "runner-endpoint", bridgeAddress: prefix,
			wantNetworkInspect: true,
		},
		{name: "container endpoint absent", wantKind: errs.KindStateConflict},
		{
			name: "container address changed", containerAttached: true, containerAddress: otherAddress,
			wantKind: errs.KindStateConflict,
		},
		{
			name: "bridge endpoint absent", containerAttached: true, containerAddress: address,
			wantNetworkInspect: true, wantKind: errs.KindStateConflict,
		},
		{
			name: "bridge endpoint changed", containerAttached: true, containerAddress: address,
			bridgeAttached: true, bridgeEndpointID: "another-endpoint", bridgeAddress: prefix,
			wantNetworkInspect: true, wantKind: errs.KindStateConflict,
		},
		{
			name: "bridge address changed", containerAttached: true, containerAddress: address,
			bridgeAttached: true, bridgeEndpointID: "runner-endpoint", bridgeAddress: otherPrefix,
			wantNetworkInspect: true, wantKind: errs.KindStateConflict,
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			inspected := container.InspectResponse{
				ID: "runner-container",
				NetworkSettings: &container.NetworkSettings{
					Networks: map[string]*network.EndpointSettings{},
				},
			}
			if scenario.containerAttached {
				inspected.NetworkSettings.Networks[plan.Network.Name] = &network.EndpointSettings{
					NetworkID: "owned-network", EndpointID: "runner-endpoint",
					IPAddress: scenario.containerAddress, IPPrefixLen: plan.Network.Subnet.Bits(),
				}
			}
			inspectionCount := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				inspectionCount++
				if r.Method != http.MethodGet || !strings.HasSuffix(r.URL.Path, "/networks/"+plan.Network.Name) {
					t.Errorf("unexpected Docker request: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				observed := network.Inspect{Network: network.Network{
					ID: "owned-network", Name: plan.Network.Name, Driver: "bridge",
					Labels: map[string]string{
						"com.groundplane.managed":   "true",
						"com.groundplane.kind":      "runner-network",
						"groundplane.runner.id":     plan.RunnerID,
						"groundplane.runtime.epoch": "1",
					},
					IPAM: network.IPAM{Config: []network.IPAMConfig{{
						Subnet: plan.Network.Subnet, Gateway: plan.Network.Gateway,
					}}},
					Options: map[string]string{"com.docker.network.bridge.name": plan.Network.BridgeName},
				}}
				if scenario.bridgeAttached {
					observed.Containers = map[string]network.EndpointResource{
						inspected.ID: {
							EndpointID: scenario.bridgeEndpointID, IPv4Address: scenario.bridgeAddress,
						},
					}
				}
				_ = json.NewEncoder(w).Encode(observed)
			}))
			defer server.Close()
			engine, err := client.New(client.WithHost(server.URL), client.WithAPIVersion("1.52"))
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()
			err = inspectRunnerEndpoint(t.Context(), engine, inspected, plan)
			kind, _ := errs.KindOf(err)
			if scenario.wantKind == 0 && err != nil || scenario.wantKind != 0 && kind != scenario.wantKind {
				t.Fatalf("inspect endpoint = %v, want kind %d", err, scenario.wantKind)
			}
			wantInspections := 0
			if scenario.wantNetworkInspect {
				wantInspections = 1
			}
			if inspectionCount != wantInspections {
				t.Fatalf("network inspections = %d, want %d", inspectionCount, wantInspections)
			}
		})
	}
}
