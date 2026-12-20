package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestDormantPostgresRestoreRequiresNoProcessOrEndpointAndExactConfig(t *testing.T) {
	for _, variant := range []string{"exact", "started before", "running", "active endpoint", "active address", "foreign mount", "foreign config"} {
		t.Run(variant, func(t *testing.T) {
			spec, expected, hash := dormantPostgresFixture()
			switch variant {
			case "started before":
				expected.State.StartedAt = time.Now().UTC()
			case "running":
				expected.State.Running = true
			case "active endpoint":
				expected.Networks[expected.Network].EndpointID = "other"
			case "active address":
				expected.Networks[expected.Network].IPAddress = "172.30.11.2"
			case "foreign mount":
				expected.Mounts[0].Name = "prior-volume"
			case "foreign config":
				expected.Labels["com.docker.compose.config-hash"] = strings.Repeat("d", 64)
			}
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
				switch strings.Join(options.Args[:2], " ") {
				case "container inspect":
					if options.Args[len(options.Args)-1] != expected.ID {
						t.Fatal("inspection did not select the exact container")
					}
					return dormantTestJSON(t, expected), nil
				case "volume inspect":
					return dormantFixtureVolume(t, spec, options.Args[len(options.Args)-1]), nil
				default:
					t.Fatalf("inspection attempted unrelated operation %v", options.Args)
					return runner.Result{}, nil
				}
			}
			err := verifyDormantPostgresContainer(t.Context(), commands, spec, expected.ID, hash)
			if (err == nil) != (variant == "exact") {
				t.Fatalf("unexpected dormant proof result: %v", err)
			}
		})
	}
}

func TestDormantPostgresRestoreCreateLeavesServingContainerUnstarted(t *testing.T) {
	spec, expected, hash := dormantPostgresFixture()
	created := false
	commands := runner.NewFake()
	commands.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
		switch strings.Join(options.Args[:2], " ") {
		case "image inspect":
			return runner.Result{Stdout: []byte(spec.image + "\n")}, nil
		case "volume inspect":
			return dormantFixtureVolume(t, spec, options.Args[len(options.Args)-1]), nil
		case "container ls":
			if !created {
				t.Fatal("creation did not run")
			}
			return runner.Result{Stdout: []byte(expected.ID + "\n")}, nil
		}
		want := []string{
			"up",
			"--no-start",
			"--no-deps",
			"--no-build",
			"--pull",
			"never",
			"--no-recreate",
			"--",
			spec.service.ComposeName,
		}
		if created || len(options.Args) < len(want) || options.Args[0] != "compose" ||
			!reflect.DeepEqual(options.Args[len(options.Args)-len(want):], want) {
			t.Fatalf("preparation issued an unsafe command %v", options.Args)
		}
		created = true
		return runner.Result{}, nil
	}
	ids, err := createDormantPostgresRestore(t.Context(), commands, spec, hash)
	if err != nil || len(ids) != 1 || ids[0] != expected.ID {
		t.Fatalf("dormant candidate creation returned %v, %v", ids, err)
	}
}

func dormantPostgresFixture() (dormantPostgresSpec, dormantPostgresContainer, [sha256.Size]byte) {
	socket := &postgres16protocol.SocketVolume{
		EnvironmentID: "env_01F7DK2TYFZMH0FM0JK1MSRPF5",
		ServiceID:     "svc_01F7DK2TYFZMH0FM0JK1MSRPF5",
	}
	service := &agentpb.ComposeService{
		ComposeName:    "replacement",
		ImageReference: "postgres@sha256:" + strings.Repeat("a", 64),
		ExpectedLabels: []*agentpb.LabelPair{{Key: "com.groundplane.managed", Value: "true"}},
	}
	volume := &agentpb.ComposeVolume{DockerName: "gp_vol_replacement", ComposeName: "replacement-data"}
	canonical := []byte("services:\n  replacement: {}\n")
	yamlHash := sha256.Sum256(canonical)
	spec := dormantPostgresSpec{
		artifact: &agentpb.ComposeArtifact{
			ProjectName:         socket.ProjectName(),
			AuthorizedVolumeDir: "/var/lib/gp/platform/test/main",
			CanonicalYaml:       canonical,
			YamlSha256:          yamlHash[:],
			Services:            []*agentpb.ComposeService{service},
			Volumes:             []*agentpb.ComposeVolume{volume},
		},
		service: service,
		data:    volume,
		socket:  socket,
		tools:   "/var/lib/gp/tools",
		image:   "sha256:" + strings.Repeat("b", 64),
		project: "prj_01F7DK2TYFZMH0FM0JK1MSRPF5",
		network: "consumer-zone",
	}
	hash := sha256.Sum256([]byte("approved"))
	expected := dormantPostgresContainer{
		ID:       strings.Repeat("a", 64),
		Image:    spec.image,
		ImageRef: service.ImageReference,
		Labels: map[string]string{
			"com.docker.compose.project":     spec.artifact.ProjectName,
			"com.docker.compose.service":     service.ComposeName,
			"com.groundplane.managed":        "true",
			"com.docker.compose.config-hash": hex.EncodeToString(hash[:]),
		},
		State:    &dormantPostgresState{Status: "created"},
		Network:  "consumer-zone",
		Networks: map[string]*dormantPostgresEndpoint{"consumer-zone": {}},
		Mounts: []dormantPostgresMount{
			{Type: "volume", Name: spec.data.DockerName, Destination: postgresRestoreDataTarget, Writable: true},
			{
				Type:        "volume",
				Name:        socket.DockerName(),
				Destination: postgres16protocol.SocketDirectory,
				Writable:    true,
			},
			{Type: "bind", Source: spec.tools, Destination: postgres16protocol.HelperDirectoryPath},
		},
	}
	return spec, expected, hash
}

func dormantFixtureVolume(t *testing.T, spec dormantPostgresSpec, name string) runner.Result {
	t.Helper()
	switch name {
	case spec.data.DockerName:
		return dormantTestJSON(t, managedVolumeInspection{Name: name, Driver: "local",
			Labels: map[string]string{
				"com.docker.compose.project": spec.artifact.ProjectName,
				"com.docker.compose.volume":  spec.data.ComposeName,
			},
			Options: map[string]string{
				"type":   "none",
				"o":      "bind",
				"device": spec.artifact.AuthorizedVolumeDir + "/" + spec.data.ComposeName,
			}})
	case spec.socket.DockerName():
		labels := spec.socket.Labels()
		labels["com.docker.compose.project"] = spec.artifact.ProjectName
		labels["com.docker.compose.volume"] = postgres16protocol.SocketVolumeComposeName
		return dormantTestJSON(t, postgresSocketInspection{Name: name, Driver: "local", Scope: "local", Labels: labels})
	default:
		t.Fatalf("inspected unrelated Docker volume %s", name)
		return runner.Result{}
	}
}

func dormantTestJSON(t *testing.T, value any) runner.Result {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return runner.Result{Stdout: encoded}
}
