package runner

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// RUN-05: a Docker 404 must cause creation, while a replay must retain the
// owned network. Unwrapping past Docker's typed error used to prevent creation.
func TestEnsureNetworkCreatesMissingNetworkAndReusesOwnedNetwork(t *testing.T) {
	plan := validRuntimePlan(t)
	creates := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/networks/create"):
			creates++
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"Id":"owned-network"}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/networks/"+plan.Network.Name):
			if creates == 0 {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"message":"network not found"}`))
				return
			}
			_ = json.NewEncoder(w).Encode(network.Inspect{
				Network: network.Network{
					ID: "owned-network", Name: plan.Network.Name, Driver: "bridge",
					Labels: map[string]string{
						"com.groundplane.managed":   "true",
						"com.groundplane.kind":      "runner-network",
						"groundplane.runner.id":     plan.RunnerID,
						"groundplane.runtime.epoch": strconv.FormatUint(plan.RuntimeEpoch, 10),
					},
					IPAM: network.IPAM{
						Config: []network.IPAMConfig{{Subnet: plan.Network.Subnet, Gateway: plan.Network.Gateway}},
					},
					Options: map[string]string{"com.docker.network.bridge.name": plan.Network.BridgeName},
				},
			})
		default:
			t.Errorf("unexpected Docker request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	engine, err := client.New(client.WithHost(server.URL), client.WithAPIVersion("1.52"))
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	for range 2 {
		if err := ensureNetwork(t.Context(), engine, plan); err != nil {
			t.Fatal(err)
		}
	}
	if creates != 1 {
		t.Fatalf("network creates = %d, want one", creates)
	}
}

func TestReplaceRunnerNetworkRotatesOnlyTheEmptyPredecessor(t *testing.T) {
	for _, scenario := range []struct {
		name     string
		attached bool
		foreign  bool
		want     errs.Kind
	}{
		{name: "empty owned predecessor"},
		{name: "attached predecessor", attached: true, want: errs.KindResourceInUse},
		{name: "another epoch", foreign: true, want: errs.KindStateConflict},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			predecessor := validRuntimePlan(t)
			candidate := predecessor.Clone()
			candidate.RuntimeEpoch++
			epoch := predecessor.RuntimeEpoch
			if scenario.foreign {
				epoch = candidate.RuntimeEpoch + 1
			}
			id := "predecessor-network"
			var state sync.Mutex
			var creates, removes int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				state.Lock()
				defer state.Unlock()
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/networks/"+candidate.Network.Name):
					if id == "" {
						w.WriteHeader(http.StatusNotFound)
						_, _ = w.Write([]byte(`{"message":"network not found"}`))
						return
					}
					observed := network.Inspect{
						Network: network.Network{
							ID: id, Name: candidate.Network.Name, Driver: "bridge",
							Labels: map[string]string{
								"com.groundplane.managed":   "true",
								"com.groundplane.kind":      "runner-network",
								"groundplane.runner.id":     candidate.RunnerID,
								"groundplane.runtime.epoch": strconv.FormatUint(epoch, 10),
							},
							IPAM: network.IPAM{Config: []network.IPAMConfig{{
								Subnet: candidate.Network.Subnet, Gateway: candidate.Network.Gateway,
							}}},
							Options: map[string]string{"com.docker.network.bridge.name": candidate.Network.BridgeName},
						},
					}
					if scenario.attached {
						observed.Containers = map[string]network.EndpointResource{"attached-container": {}}
					}
					_ = json.NewEncoder(w).Encode(observed)
				case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/networks/predecessor-network"):
					removes++
					id = ""
					w.WriteHeader(http.StatusNoContent)
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/networks/create"):
					creates++
					var request struct{ Labels map[string]string }
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
					}
					epoch, _ = strconv.ParseUint(request.Labels["groundplane.runtime.epoch"], 10, 64)
					id = "candidate-network"
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write([]byte(`{"Id":"candidate-network"}`))
				default:
					t.Errorf("unexpected Docker request: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			engine, err := client.New(client.WithHost(server.URL), client.WithAPIVersion("1.52"))
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()
			for range 2 {
				err := replaceRunnerNetwork(t.Context(), engine, predecessor, candidate)
				kind, _ := errs.KindOf(err)
				if scenario.want == 0 && err != nil || scenario.want != 0 && kind != scenario.want {
					t.Fatalf("replace network = %v, want kind %d", err, scenario.want)
				}
			}
			wantMutations := 0
			if scenario.want == 0 {
				wantMutations = 1
			}
			state.Lock()
			defer state.Unlock()
			if creates != wantMutations || removes != wantMutations {
				t.Fatalf("Docker created %d and removed %d networks, want %d each", creates, removes, wantMutations)
			}
		})
	}
}
