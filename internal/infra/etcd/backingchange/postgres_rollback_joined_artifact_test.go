package backingchange

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func publicationFixtureRetainedArtifact(
	t *testing.T,
	target change.FenceTarget,
	networkID string,
) *agentpb.ComposeArtifact {
	t.Helper()
	directory, err := environmentpath.Derive(environmentpath.DefaultVolumeRoot, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindBacking, ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID,
	})
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(networkID)
	if err != nil {
		t.Fatal(err)
	}
	physicalVolume := "gp_vol_" + strings.ToLower(target.DataVolumeID)
	document := fmt.Sprintf(`services:
  postgres:
    image: %s
    restart: unless-stopped
    networks:
      backing: {aliases: [%s]}
    volumes:
      - {type: volume, source: retained, target: /var/lib/postgresql/data}
networks:
  backing: {external: true, name: %s}
volumes:
  retained:
    name: %s
    driver: local
    driver_opts: {type: none, o: bind, device: %s/retained}
`, target.ImageID, backingendpoint.New(target.ServiceID), network, physicalVolume, directory)
	hash := sha256.Sum256([]byte(document))
	return &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig), OwnerId: target.EnvironmentID,
		OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, ProjectName: "gp-" + strings.ToLower(target.EnvironmentID),
		AuthorizedVolumeDir: directory, CanonicalYaml: []byte(document), YamlSha256: hash[:],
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
			{VolumeId: target.DataVolumeID, ComposeName: "retained", DockerName: physicalVolume,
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
}
