package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"text/template"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestPostgresRestoreEnableReconcilesOneExactStart(t *testing.T) {
	for _, variant := range []string{"lost reply after start", "lost reply while created", "fence lost before dispatch", "previously consumed claim"} {
		t.Run(variant, func(t *testing.T) {
			spec, expected, _ := dormantPostgresFixture()
			intent := PostgresRestoreStartIntent{Prepared: DormantPostgresRestore{ContainerID: expected.ID}}
			networkID := strings.Repeat("d", 64)
			runtime := postgresRestoreRuntime{dormantPostgresContainer: expected, SelectedNetwork: networkID,
				Networks: map[string]*postgresRestoreEndpoint{spec.network: {NetworkID: networkID}}}
			var events []string
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
				if !slices.Equal(options.Args, []string{"container", "start", expected.ID}) || len(events) == 0 ||
					events[len(events)-1] != "fence" {
					t.Fatalf("unsafe or unfenced start %v after %v", options.Args, events)
				}
				events = append(events, "start")
				if variant == "lost reply after start" {
					runtime.State = &dormantPostgresState{
						Status:    "running",
						Running:   true,
						PID:       120,
						StartedAt: time.Now().UTC(),
					}
					runtime.Networks[spec.network] = &postgresRestoreEndpoint{NetworkID: networkID,
						dormantPostgresEndpoint: dormantPostgresEndpoint{
							EndpointID: strings.Repeat("a", 64),
							IPAddress:  "172.30.11.5",
						},
						Aliases: []string{backingendpoint.New(spec.service.GetServiceId())}}
				}
				return runner.Result{
						ExitCode: 1,
						Stderr:   []byte("protected daemon output"),
					}, errs.New(
						errs.KindRequestFailed,
						"injected lost daemon response",
					)
			}
			claims, fences := 0, 0
			guard := PostgresRestoreStartGuard{
				VerifyFence: func(context.Context, PostgresRestoreStartIntent) error {
					events = append(events, "fence")
					fences++
					if variant == "fence lost before dispatch" && fences == 2 {
						return errs.New(errs.KindStateConflict, "fence changed")
					}
					return nil
				},
				RecordStart: func(context.Context, PostgresRestoreStartIntent) error {
					events = append(events, "record")
					claims++
					if claims > 1 || variant == "previously consumed claim" {
						return errs.New(errs.KindStateConflict, "start already claimed")
					}
					return nil
				},
			}
			inspect := func(context.Context) (postgresRestoreRuntime, error) {
				events = append(events, "inspect")
				return runtime, nil
			}
			started, err := enablePreparedPostgres(t.Context(), commands, spec, intent, guard, inspect)
			if variant == "lost reply after start" {
				if err != nil || started.Prepared.ContainerID != expected.ID || started.NetworkID != networkID ||
					started.Address != "172.30.11.5" {
					t.Fatalf("could not reconcile exact successful start: %+v %v", started, err)
				}
			} else if err == nil {
				t.Fatal("unguarded or unresolved start was acknowledged")
			}
			if variant == "lost reply while created" &&
				!strings.Contains(err.Error(), "could not confirm dispatch of the PostgreSQL restore candidate start") {
				t.Fatalf("unexpected start failure: %v", err)
			}
			if _, err := enablePreparedPostgres(t.Context(), commands, spec, intent, guard, inspect); err == nil {
				t.Fatal("enable retry dispatched or accepted a duplicate start")
			}
			expectedStarts := 0
			if strings.HasPrefix(variant, "lost reply") {
				expectedStarts = 1
			}
			starts := 0
			for _, event := range events {
				if event == "start" {
					starts++
				}
			}
			if starts != expectedStarts {
				t.Fatalf("start dispatches %d, want %d, events %v", starts, expectedStarts, events)
			}
		})
	}
}

func TestPostgresRestoreRuntimeInspectHandlesOptionalDockerHealth(t *testing.T) {
	formatter, err := template.New("Docker inspect").Option("missingkey=error").
		Funcs(template.FuncMap{"json": func(value any) (string, error) {
			encoded, err := json.Marshal(value)
			return string(encoded), err
		}}).Parse(postgresRestoreRuntimeFormat)
	if err != nil {
		t.Fatal(err)
	}
	state := map[string]any{"Status": "created"}
	inspect := map[string]any{
		"Id": "candidate", "Image": "local-image", "RestartCount": 0, "Mounts": []any{}, "State": state,
		"Config":     map[string]any{"Image": "approved-image", "Labels": map[string]string{}},
		"HostConfig": map[string]any{"NetworkMode": "approved-bridge"},
		"NetworkSettings": map[string]any{
			"SandboxID":  "",
			"SandboxKey": "",
			"Networks":   map[string]any{},
			"Ports":      map[string]any{},
		},
	}
	decode := func() postgresRestoreRuntime {
		t.Helper()
		var output bytes.Buffer
		if err := formatter.Execute(&output, inspect); err != nil {
			t.Fatal(err)
		}
		var observed postgresRestoreRuntime
		if err := json.Unmarshal(output.Bytes(), &observed); err != nil {
			t.Fatal(err)
		}
		return observed
	}
	created := decode()
	if !neverStartedPostgres(created.State) || created.healthStatus() != "" {
		t.Fatalf("Created runtime without a Docker health record was not recognized: %+v", created)
	}
	state["Status"], state["Running"], state["PID"] = "running", true, 100
	state["Health"] = map[string]any{"Status": "healthy", "Log": []any{}}
	running := decode()
	if neverStartedPostgres(running.State) || running.healthStatus() != "healthy" {
		t.Fatalf("running runtime did not decode its Docker health record: %+v", running)
	}
}

func TestPostgresRestoreSelectsTheSealedExternalZone(t *testing.T) {
	spec, _, _ := dormantPostgresFixture()
	spec.service.ServiceId = spec.socket.ServiceID
	const network = "gp_net_net_01F7DK2TYFZMH0FM0JK1MSRPF5"
	for _, variant := range []string{"approved", "nonexternal", "missing alias"} {
		t.Run(variant, func(t *testing.T) {
			alias := backingendpoint.New(spec.service.ServiceId)
			if variant == "missing alias" {
				alias = "different-service"
			}
			spec.artifact.CanonicalYaml = []byte(fmt.Sprintf(
				"services:\n  replacement:\n    networks:\n      zone:\n        aliases: [%s]\nnetworks:\n  zone: {name: %s, external: %t}\n",
				alias,
				network,
				variant != "nonexternal",
			))
			selected, err := selectedPostgresRestoreNetwork(spec.artifact, spec.service)
			if variant == "approved" && (selected != network || err != nil) || variant != "approved" && err == nil {
				t.Fatalf("external zone selection returned %q, %v", selected, err)
			}
		})
	}
}

func TestPostgresRestoreSQLHealthRequiresCurrentPostmaster(t *testing.T) {
	started := time.Now().UTC().Truncate(time.Second).Add(-time.Minute)
	valid := "160011|" + started.Add(time.Second).Format(time.RFC3339Nano) + "\n"
	version, _, err := parseServingPostgresProbe([]byte(valid), started)
	if err != nil || version != "16.11" {
		t.Fatalf("valid SQL health result was rejected: %s %v", version, err)
	}
	for _, wrong := range []string{"", strings.Replace(valid, "160011", "150011", 1), "160011|" + started.Add(-time.Hour).Format(time.RFC3339Nano), valid + valid} {
		if _, _, err := parseServingPostgresProbe([]byte(wrong), started); err == nil {
			t.Fatal("invalid or stale PostgreSQL health result was accepted")
		}
	}
}
