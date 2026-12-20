package environmentprojection

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackRetainedArtifactPinsPhysicalImageVolumeAndSocket(t *testing.T) {
	t.Parallel()
	topology, artifact := managedRollbackRetainedArtifactFixture(t)
	raw, topology := managedRollbackRetainedArtifactBytes(t, topology, artifact)
	selected, service, err := openRetainedManagedRollbackArtifact(raw, topology)
	if err != nil || selected.GetArtifactId() != topology.PrimaryArtifactID ||
		service.GetServiceId() != topology.Primary.ServiceID || service.GetServiceId() == topology.ServiceID {
		t.Fatalf("did not select the original physical primary: %v", err)
	}
	changed := append([]byte(nil), raw...)
	changed[len(changed)-1] ^= 1
	if _, _, err := openRetainedManagedRollbackArtifact(changed, topology); err == nil {
		t.Fatal("accepted different physical Compose bytes")
	}
	for name, substitute := range map[string]func(*agentpb.ComposeArtifact){
		"different named volume": func(artifact *agentpb.ComposeArtifact) { artifact.Volumes[0].VolumeId = ids.New(ids.KindVolume) },
		"socket readonly": func(artifact *agentpb.ComposeArtifact) {
			artifact.CanonicalYaml = []byte(strings.Replace(string(artifact.CanonicalYaml), "nocopy: true", "nocopy: false", 1))
		},
		"different data mount": func(artifact *agentpb.ComposeArtifact) {
			artifact.CanonicalYaml = []byte(strings.Replace(string(artifact.CanonicalYaml), "/var/lib/postgresql/data", "/unreviewed/data", 1))
		},
		"different runtime image": func(artifact *agentpb.ComposeArtifact) {
			selected := artifact.Services[0]
			image := "sha256:" + strings.Repeat("f", 64)
			artifact.CanonicalYaml = []byte(strings.Replace(string(artifact.CanonicalYaml), selected.ImageReference, image, 1))
			selected.ImageReference = image
		},
	} {
		t.Run(name, func(t *testing.T) {
			modified := proto.CloneOf(artifact)
			substitute(modified)
			raw, updated := managedRollbackRetainedArtifactBytes(t, topology, modified)
			if _, _, err := openRetainedManagedRollbackArtifact(raw, updated); err == nil {
				t.Fatal("a renewed artifact checksum did not bind the exact original resources")
			}
		})
	}
}

func managedRollbackRetainedArtifactFixture(t *testing.T) (change.ManagedPostgresTopology, *agentpb.ComposeArtifact) {
	t.Helper()
	target := change.FenceTarget{
		Engine:           change.Postgres,
		ProjectID:        ids.New(ids.KindProject),
		EnvironmentID:    ids.New(ids.KindEnvironment),
		ServiceID:        ids.New(ids.KindService),
		AppliedPlanID:    ids.New(ids.KindPlan),
		RenderGeneration: 7,
		ImageID:          "sha256:" + strings.Repeat("a", 64),
		DataVolumeID:     ids.New(ids.KindVolume),
		DataVolumeKey:    "retained",
	}
	target.ComposeName = "gp-db-instance-" + strings.ToLower(target.ServiceID)
	directory, err := environmentpath.Derive(
		environmentpath.DefaultVolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID},
	)
	if err != nil {
		t.Fatal(err)
	}
	physical := "gp_vol_" + strings.ToLower(target.DataVolumeID)
	socket := postgres16protocol.SocketVolume{EnvironmentID: target.EnvironmentID, ServiceID: target.ServiceID}
	yaml := fmt.Sprintf(`services:
  %s:
    image: %s
    volumes:
      - {type: volume, source: retained, target: /var/lib/postgresql/data}
      - {type: volume, source: gp-postgres-socket, target: /var/run/postgresql, volume: {nocopy: true}}
volumes:
  retained:
    name: %s
    driver: local
    driver_opts: {type: none, o: bind, device: %s/retained}
  gp-postgres-socket:
    name: %s
    driver: local
    labels:
      com.groundplane.managed: "true"
      com.groundplane.kind: postgres-backup-socket
      com.groundplane.environment-id: %s
      com.groundplane.service-id: %s
`, target.ComposeName, target.ImageID, physical, directory, socket.DockerName(), target.EnvironmentID, target.ServiceID)
	artifact := &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig), OwnerId: target.EnvironmentID,
		OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, ProjectName: "gp-" + strings.ToLower(target.EnvironmentID),
		AuthorizedVolumeDir: directory, CanonicalYaml: []byte(yaml),
		Services: []*agentpb.ComposeService{
			{ServiceId: target.ServiceID, ComposeName: target.ComposeName, ImageReference: target.ImageID,
				ExpectedReplicas: 1, PostgresToolsImage: "registry.example.test/postgres-tools@sha256:" + strings.Repeat("b", 64),
				ExpectedLabels: []*agentpb.LabelPair{
					{
						Key:   "com.groundplane.environment-id",
						Value: target.EnvironmentID,
					}, {Key: "com.groundplane.kind", Value: "service"},
					{
						Key:   "com.groundplane.managed",
						Value: "true",
					}, {Key: "com.groundplane.plan-id", Value: target.AppliedPlanID},
					{
						Key:   "com.groundplane.project-id",
						Value: target.ProjectID,
					}, {Key: "com.groundplane.render-generation", Value: "7"},
					{Key: "com.groundplane.service-id", Value: target.ServiceID},
				}},
		},
		Volumes: []*agentpb.ComposeVolume{
			{VolumeId: target.DataVolumeID, ComposeName: target.DataVolumeKey, DockerName: physical,
				ExpectedLabels: []*agentpb.LabelPair{
					{
						Key:   "com.groundplane.environment-id",
						Value: target.EnvironmentID,
					}, {Key: "com.groundplane.kind", Value: "volume"},
					{
						Key:   "com.groundplane.managed",
						Value: "true",
					}, {Key: "com.groundplane.project-id", Value: target.ProjectID},
				}},
		},
	}
	return change.ManagedPostgresTopology{
		ServiceID:         ids.New(ids.KindService),
		Primary:           target,
		PrimaryArtifactID: artifact.ArtifactId,
	}, artifact
}

func managedRollbackRetainedArtifactBytes(
	t *testing.T,
	topology change.ManagedPostgresTopology,
	artifact *agentpb.ComposeArtifact,
) ([]byte, change.ManagedPostgresTopology) {
	t.Helper()
	yaml := sha256.Sum256(artifact.CanonicalYaml)
	artifact.YamlSha256 = yaml[:]
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	topology.PrimaryArtifactSHA256 = hex.EncodeToString(digest[:])
	return raw, topology
}
