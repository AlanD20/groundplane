package composerender

import (
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/compose-spec/compose-go/v2/types"
)

// BAK-22: initial provisioning seals a separately owned socket without
// changing the legacy database's mount layout on an ordinary re-render.
func TestPostgresSocketProjectionRetainsExistingRuntimeLayout(t *testing.T) {
	identity := postgres16protocol.SocketVolume{
		EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID:     ids.New(ids.KindService),
	}
	for _, enabled := range []bool{false, true} {
		project := &types.Project{Name: identity.ProjectName(), Volumes: types.Volumes{},
			Services: types.Services{"db": {Name: "db", Image: "postgres:16-alpine"}}}
		service := &agentpb.ComposeService{ServiceId: identity.ServiceID, ComposeName: "db"}
		err := projectPostgresBackupTools(project, []*agentpb.ComposeService{service}, []composeidentity.Resource{{
			ID: identity.ServiceID, PostgresSocket: enabled,
			PostgresToolsImage: "ghcr.io/fixture/postgres16-tools@sha256:" + strings.Repeat("a", 64),
		}}, identity.EnvironmentID)
		if err != nil {
			t.Fatal(err)
		}
		value, err := project.MarshalYAML()
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(value)
		artifact := &agentpb.ComposeArtifact{OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT,
			OwnerId: identity.EnvironmentID, ProjectName: project.Name, CanonicalYaml: value, YamlSha256: digest[:]}
		socket, err := postgres16protocol.SelectSocketVolume(artifact, service)
		if err != nil || (socket != nil) != enabled || socket != nil && *socket != identity {
			t.Fatalf("enabled=%v socket=%+v err=%v", enabled, socket, err)
		}
	}
}
