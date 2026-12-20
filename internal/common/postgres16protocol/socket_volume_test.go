package postgres16protocol

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestDataScopedSocketRequiresExactMountedVolume(t *testing.T) {
	identity := SocketVolume{EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
		DataVolumeID: ids.New(ids.KindVolume)}
	legacy := SocketVolume{EnvironmentID: identity.EnvironmentID, ServiceID: identity.ServiceID}
	dockerData := "gp_vol_" + strings.ToLower(identity.DataVolumeID)
	service := &agentpb.ComposeService{
		ServiceId:          identity.ServiceID,
		ComposeName:        "database",
		PostgresToolsImage: "fixture",
	}
	canonical := fmt.Sprintf(`services:
  database:
    volumes:
      - {type: volume, source: data, target: /var/lib/postgresql/data}
      - {type: volume, source: gp-postgres-socket, target: /var/run/postgresql, volume: {nocopy: true}}
volumes:
  data: {name: %s, driver: local}
  gp-postgres-socket:
    driver: local
    name: %s
    labels:
      com.groundplane.managed: "true"
      com.groundplane.kind: postgres-backup-socket
      com.groundplane.environment-id: %s
      com.groundplane.service-id: %s
      com.groundplane.data-volume-id: %s
`, dockerData, identity.DockerName(), identity.EnvironmentID, identity.ServiceID, identity.DataVolumeID)
	for _, test := range []struct {
		name      string
		yaml      string
		volumes   []*agentpb.ComposeVolume
		workloads []*agentpb.ComposeService
		valid     bool
	}{
		{name: "exact mounted data", yaml: canonical,
			volumes:   []*agentpb.ComposeVolume{{VolumeId: identity.DataVolumeID, ComposeName: "data", DockerName: dockerData}},
			workloads: []*agentpb.ComposeService{service}, valid: true},
		{name: "untracked data label", yaml: canonical, workloads: []*agentpb.ComposeService{service}},
		{name: "wrong data metadata", yaml: canonical, workloads: []*agentpb.ComposeService{service},
			volumes: []*agentpb.ComposeVolume{{VolumeId: ids.New(ids.KindVolume), ComposeName: "data", DockerName: dockerData}}},
		{name: "wrong mount", yaml: strings.Replace(canonical, "source: data,", "source: other,", 1),
			workloads: []*agentpb.ComposeService{service},
			volumes:   []*agentpb.ComposeVolume{{VolumeId: identity.DataVolumeID, ComposeName: "data", DockerName: dockerData}}},
		{name: "different service", yaml: canonical,
			workloads: []*agentpb.ComposeService{{ServiceId: ids.New(ids.KindService), ComposeName: "database", PostgresToolsImage: "fixture"}},
			volumes:   []*agentpb.ComposeVolume{{VolumeId: identity.DataVolumeID, ComposeName: "data", DockerName: dockerData}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			digest := sha256.Sum256([]byte(test.yaml))
			artifact := &agentpb.ComposeArtifact{OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT,
				OwnerId: identity.EnvironmentID, ProjectName: identity.ProjectName(), CanonicalYaml: []byte(test.yaml),
				YamlSha256: digest[:], Services: test.workloads, Volumes: test.volumes}
			selected, err := SelectSocketVolume(artifact, service)
			if (err == nil) != test.valid || test.valid && (selected == nil || *selected != identity) {
				t.Fatalf("got socket=%+v err=%v", selected, err)
			}
		})
	}
	for _, expected := range []SocketVolume{identity, legacy} {
		opened, err := OpenSocketVolumeName(
			identity.EnvironmentID,
			identity.ServiceID,
			identity.DataVolumeID,
			expected.DockerName(),
		)
		if err != nil || opened != expected {
			t.Fatalf("could not reopen exact socket name: %v", err)
		}
	}
	if _, err := OpenSocketVolumeName(
		identity.EnvironmentID,
		identity.ServiceID,
		ids.New(ids.KindVolume),
		identity.DockerName(),
	); err == nil {
		t.Fatal("foreign Volume scope reopened the socket name")
	}
	labels := identity.Labels()
	labels["com.docker.compose.project"] = identity.ProjectName()
	labels["com.docker.compose.volume"] = SocketVolumeComposeName
	if !identity.MatchesDockerLabels(labels) || legacy.MatchesDockerLabels(labels) {
		t.Fatal("data-scoped Docker labels were not exclusive")
	}
	delete(labels, socketDataVolumeLabel)
	if identity.MatchesDockerLabels(labels) || !legacy.MatchesDockerLabels(labels) {
		t.Fatal("legacy Docker labels were not exclusive")
	}
}

// BAK-22: a sealed physical backup cannot select a socket that is shared,
// externally provisioned, or attached to the wrong database runtime.
func TestSelectSocketVolumeRejectsUnownedRuntimeSockets(t *testing.T) {
	identity := SocketVolume{EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService)}
	service := &agentpb.ComposeService{
		ServiceId:          identity.ServiceID,
		ComposeName:        "database",
		PostgresToolsImage: "fixture",
	}
	mount := `
      - type: volume
        source: gp-postgres-socket
        target: /var/run/postgresql
        volume:
          nocopy: true`
	labels := fmt.Sprintf(`
      com.groundplane.managed: "true"
      com.groundplane.kind: postgres-backup-socket
      com.groundplane.environment-id: %s
      com.groundplane.service-id: %s`, identity.EnvironmentID, identity.ServiceID)
	declaration := fmt.Sprintf(`
volumes:
  gp-postgres-socket:
    driver: local
    name: %s
    labels:%s`, identity.DockerName(), labels)
	base := `services:
  database:
    image: postgres:16-alpine
    volumes:
      - type: volume
        source: data
        target: /var/lib/postgresql/data`
	sharedConsumer := `
  consumer:
    image: fixture
    volumes:
      - type: volume
        source: gp-postgres-socket
        target: /db-socket`
	for _, candidate := range []struct {
		name  string
		yaml  string
		valid bool
		found bool
	}{
		{name: "owned", yaml: base + mount + declaration, valid: true, found: true},
		{name: "legacy without socket", yaml: base, valid: true},
		{name: "missing declaration", yaml: base + mount},
		{name: "shared with application", yaml: base + mount + sharedConsumer + declaration},
		{name: "aliased name", yaml: base + mount + declaration + "\n  another-volume:\n    name: " + identity.DockerName()},
		{name: "externally configured", yaml: base + mount + declaration + "\n    external: true"},
		{name: "driver for host data", yaml: base + mount + declaration + "\n    driver_opts:\n      device: /var/lib/postgresql"},
	} {
		t.Run(candidate.name, func(t *testing.T) {
			digest := sha256.Sum256([]byte(candidate.yaml))
			artifact := &agentpb.ComposeArtifact{OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT,
				OwnerId: identity.EnvironmentID, ProjectName: identity.ProjectName(),
				CanonicalYaml: []byte(candidate.yaml), YamlSha256: digest[:]}
			volume, err := SelectSocketVolume(artifact, service)
			if (err == nil) != candidate.valid || (volume != nil) != candidate.found ||
				volume != nil && *volume != identity {
				t.Fatalf("got volume=%+v err=%v", volume, err)
			}
		})
	}
}
