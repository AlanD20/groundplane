package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestManagedRestoreDormantReadbackRequiresInactiveExactPrivateCandidate(t *testing.T) {
	created := time.Now().UTC().Add(-time.Minute)
	const address = "10.40.0.4"
	bridge := strings.Repeat("b", 64)
	for _, trial := range []struct {
		name       string
		change     func(map[string]any, map[string]any)
		wantVolume bool
	}{
		{name: "exact static attachment", wantVolume: true},
		{name: "other static address", change: func(_ map[string]any, endpoint map[string]any) {
			endpoint["IPAMConfig"] = map[string]any{"IPv4Address": "10.40.0.5"}
		}},
		{name: "already attached", change: func(_ map[string]any, endpoint map[string]any) {
			endpoint["EndpointID"] = strings.Repeat("c", 64)
		}},
		{name: "other private bridge", change: func(_ map[string]any, endpoint map[string]any) {
			endpoint["NetworkID"] = strings.Repeat("c", 64)
		}},
		{name: "restart enabled", change: func(observed, _ map[string]any) { observed["RestartName"] = "unless-stopped" }},
		{name: "older generation", change: func(observed, _ map[string]any) { observed["Created"] = created.Add(-time.Hour) }},
	} {
		t.Run(trial.name, func(t *testing.T) {
			spec, base, hash := dormantPostgresFixture()
			managed := ManagedPostgresRestoreDormancy{Reviewed: backingchange.ManagedEndpointAuthority{
				UpstreamNetwork: backingchange.ManagedEndpointNetwork{DockerID: bridge},
				Transition: backingendpoint.ManagedTransition{
					After: backingendpoint.ManagedRoute{Upstream: netip.MustParseAddr(address)},
				},
			}, Admission: backingchange.ManagedPostgresDormantAdmission{AdmittedAt: created.Add(-time.Second), Replay: true}}
			var observed map[string]any
			if err := json.Unmarshal(dormantTestJSON(t, base).Stdout, &observed); err != nil {
				t.Fatal(err)
			}
			endpoint := map[string]any{"NetworkID": bridge, "IPAMConfig": map[string]any{"IPv4Address": address}}
			observed["Networks"] = map[string]any{spec.network: endpoint}
			observed["Created"], observed["RestartName"] = created, "no"
			if trial.change != nil {
				trial.change(observed, endpoint)
			}
			volumeReads := 0
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, invocation runner.RunCmdOpts) (runner.Result, error) {
				switch strings.Join(invocation.Args[:2], " ") {
				case "container inspect":
					if invocation.Args[len(invocation.Args)-1] != base.ID {
						t.Fatal("looked up a different candidate")
					}
					return dormantTestJSON(t, observed), nil
				case "volume inspect":
					volumeReads++
					return dormantFixtureVolume(t, spec, invocation.Args[len(invocation.Args)-1]), nil
				default:
					t.Fatalf("readback attempted an unapproved Docker command %v", invocation.Args)
					return runner.Result{}, nil
				}
			}
			err := inspectManagedRestoreDormantContainer(
				t.Context(),
				commands,
				spec,
				base.ID,
				hash,
				managed.Reviewed,
				managed.Admission.AdmittedAt,
			)
			if trial.wantVolume && (err != nil || volumeReads != 2) ||
				!trial.wantVolume && (err == nil || volumeReads != 0) {
				t.Fatalf("readback returned %v after %d candidate volume checks", err, volumeReads)
			}
		})
	}
}
