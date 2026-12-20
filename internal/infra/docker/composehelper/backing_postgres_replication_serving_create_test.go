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

func TestPostgresNativeReplicationServingCreateReadbackRequiresInactiveReviewedRuntime(t *testing.T) {
	created, bridge := time.Now().UTC().Add(-time.Second), strings.Repeat("d", 64)
	address := netip.MustParseAddr("172.29.2.9")
	managed := &backingchange.ManagedEndpointAuthority{
		Transition: backingendpoint.ManagedTransition{After: backingendpoint.ManagedRoute{Upstream: address}},
	}
	for _, variant := range []string{"exact", "wrong network", "wrong address", "application traffic", "host port", "already started", "autorestart"} {
		t.Run(variant, func(t *testing.T) {
			spec, base, hash := dormantPostgresFixture()
			var actual map[string]any
			if err := json.Unmarshal(dormantTestJSON(t, base).Stdout, &actual); err != nil {
				t.Fatal(err)
			}
			endpoint := map[string]any{
				"NetworkID":  bridge,
				"IPAMConfig": map[string]any{"IPv4Address": address.String()},
			}
			actual["Networks"] = map[string]any{spec.network: endpoint}
			actual["Created"], actual["RestartName"] = created, "no"
			switch variant {
			case "wrong network":
				endpoint["NetworkID"] = strings.Repeat("e", 64)
			case "wrong address":
				endpoint["IPAMConfig"] = map[string]any{"IPv4Address": "172.29.2.10"}
			case "application traffic":
				endpoint["EndpointID"] = strings.Repeat("e", 64)
			case "host port":
				actual["Ports"] = map[string]any{
					"5432/tcp": []map[string]string{{"HostIp": "0.0.0.0", "HostPort": "5432"}},
				}
			case "already started":
				actual["State"] = map[string]any{"Status": "running", "Running": true, "StartedAt": created}
			case "autorestart":
				actual["RestartName"] = "always"
			}
			commands := runner.NewFake()
			volumeReads := 0
			commands.RunFunc = func(_ context.Context, invocation runner.RunCmdOpts) (runner.Result, error) {
				switch strings.Join(invocation.Args[:2], " ") {
				case "container inspect":
					return dormantTestJSON(t, actual), nil
				case "volume inspect":
					volumeReads++
					return dormantFixtureVolume(t, spec, invocation.Args[len(invocation.Args)-1]), nil
				default:
					t.Fatalf("readback attempted an unapproved Docker command %v", invocation.Args)
					return runner.Result{}, nil
				}
			}
			at, err := inspectPostgresReplicationServingCreated(
				t.Context(),
				commands,
				managed,
				spec,
				base.ID,
				bridge,
				hash,
			)
			if variant == "exact" && (err != nil || at != created || volumeReads != 2) ||
				variant != "exact" && (err == nil || volumeReads != 0) {
				t.Fatalf(
					"readback accepted %s with time %v, error %v and %d volume checks",
					variant,
					at,
					err,
					volumeReads,
				)
			}
		})
	}
}
