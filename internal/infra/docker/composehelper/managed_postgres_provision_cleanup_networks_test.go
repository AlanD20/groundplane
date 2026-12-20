package composehelper

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestManagedProvisionCleanupRemovesOnlyVerifiedEmptyBridge(t *testing.T) {
	var upstream ensuredNetwork
	if err := json.Unmarshal([]byte(`{"Name":"private-upstream","Internal":true,"AllowGPDNS":true,
		"Labels":{"gp-owner":"pg"},"IPAM":{"Config":[{"Subnet":"172.29.2.0/28","Gateway":"172.29.2.1"}]}}`), &upstream); err != nil {
		t.Fatal(err)
	}
	spec := managedPostgresDormantSpec{upstream: upstream, consumer: ensuredNetwork{Name: "consumer-bridge"}}
	finished := time.Now().UTC()
	admitted := finished.Add(-time.Minute)
	savedID := strings.Repeat("a", 64)
	stage := backingprovision.ManagedUpstreamBridge
	recovery := backingprovision.ManagedPostgresRecovery{Boundary: backingprovision.ManagedPostgresProgress{
		Receipts: []backingprovision.ManagedPostgresReceipt{
			// A receipt is addressed by its configured stage order.
			{}, {}, {},
			{Grant: backingprovision.ManagedPostgresGrant{Stage: stage, AdmittedAt: admitted},
				Observation: backingprovision.ManagedPostgresObservation{
					Stage:      stage,
					Object:     savedID,
					ObservedAt: finished,
				}},
		},
	}}
	for _, trial := range []struct {
		name        string
		id          string
		connections string
		wantRemove  bool
	}{
		{"owned and empty", savedID, "{}", true},
		{"active peer", savedID, `{"peer":{}}`, false},
		{"replacement ID", strings.Repeat("b", 64), "{}", false},
	} {
		t.Run(trial.name, func(t *testing.T) {
			present, removes := true, 0
			docker := runner.NewFake()
			docker.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
				command := strings.Join(call.Args, " ")
				switch {
				case strings.Contains(command, "name=^consumer-bridge$"):
					return runner.Result{}, nil
				case strings.Contains(command, "name=^private-upstream$"):
					if present {
						return runner.Result{Stdout: []byte(trial.id + " private-upstream")}, nil
					}
				case strings.Contains(command, "network inspect"):
					return runner.Result{
						Stdout: []byte(
							`{"Id":"` + trial.id + `","Name":"private-upstream","Driver":"bridge","Internal":true,
						"Scope":"local","Created":"` + admitted.Add(time.Second).Format(time.RFC3339Nano) + `","Labels":{"gp-owner":"pg"},
						"IPAM":{"Driver":"default","Config":[{"Subnet":"172.29.2.0/28","Gateway":"172.29.2.1"}]},
						"Containers":` + trial.connections + `}`,
						),
					}, nil
				case command == "network rm -- "+savedID:
					removes++
					present = false
					return runner.Result{ExitCode: 1}, errors.New("lost removal reply")
				case strings.Contains(command, "network ls") && strings.Contains(command, "id="+savedID):
					if present {
						return runner.Result{Stdout: []byte(savedID)}, nil
					}
				default:
					t.Fatalf("unexpected Docker request %q", command)
				}
				return runner.Result{}, nil
			}
			err := cleanupManagedProvisionNetworks(t.Context(), docker, spec, recovery, finished)
			if (err == nil) != trial.wantRemove || (removes == 1) != trial.wantRemove {
				t.Fatalf("unexpected bridge cleanup, removals=%d, error=%v", removes, err)
			}
			if trial.wantRemove {
				if err := cleanupManagedProvisionNetworks(t.Context(), docker, spec, recovery, finished); err != nil ||
					removes != 1 {
					t.Fatalf("replayed bridge cleanup removed a second object: %v", err)
				}
			}
		})
	}
}
