package backup

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestInstanceBackupSelectsOnlyTheExactManagedDataMount(t *testing.T) {
	volumeID := ids.New(ids.KindVolume)
	dockerName := "gp_vol_" + strings.ToLower(volumeID)
	workload := &agentpb.ComposeService{ComposeName: "database"}
	const dataTarget = "/var/lib/mysql"
	const dataMount = "    - type: volume\n      source: data\n      target: %s\n"
	for _, test := range []struct {
		name, mounts string
		forgery      string
		wantError    bool
	}{
		{name: "owned data", mounts: fmt.Sprintf(dataMount, dataTarget)},
		{name: "wrong target", mounts: fmt.Sprintf(dataMount, "/other"), wantError: true},
		{name: "duplicate mount", mounts: strings.Repeat(fmt.Sprintf(dataMount, dataTarget), 2), wantError: true},
		{name: "partial volume", mounts: fmt.Sprintf(dataMount, dataTarget) + "      volume:\n        subpath: only-this-table\n", wantError: true},
		{name: "wrong Docker volume", mounts: fmt.Sprintf(dataMount, dataTarget), forgery: "some-other-volume", wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			contents := "services:\n  database:\n    volumes:\n" + test.mounts
			digest := sha256.Sum256([]byte(contents))
			name := dockerName
			if test.forgery != "" {
				name = test.forgery
			}
			artifact := &agentpb.ComposeArtifact{CanonicalYaml: []byte(contents), YamlSha256: digest[:],
				Volumes: []*agentpb.ComposeVolume{{ComposeName: "data", VolumeId: volumeID, DockerName: name}}}
			selected, err := instanceBackupDataVolume(artifact, workload, dataTarget)
			if test.wantError {
				if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict || selected != "" {
					t.Fatalf("unsafe data mount selected: %q, %v", selected, err)
				}
				return
			}
			if err != nil || selected != dockerName {
				t.Fatalf("managed data mount = %q, %v", selected, err)
			}
		})
	}
}

func TestPostgresInstanceBackupRejectsLegacyContainerWithoutManagedSocket(t *testing.T) {
	environmentID, serviceID := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	contents := []byte("services:\n  database:\n    volumes: []\n")
	digest := sha256.Sum256(contents)
	artifact := &agentpb.ComposeArtifact{
		OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, OwnerId: environmentID,
		ProjectName: "gp-" + strings.ToLower(environmentID), CanonicalYaml: contents, YamlSha256: digest[:],
	}
	workload := &agentpb.ComposeService{
		ComposeName:        "database",
		ServiceId:          serviceID,
		PostgresToolsImage: "postgres-backup-tools",
	}
	authority, err := readPostgresInstanceBackupAuthority(
		context.Background(),
		nil,
		backupplanning.BackupInstanceSourceInput{
			EnvironmentID: environmentID,
			ServiceID:     serviceID,
		},
		artifact,
		workload,
	)
	if kind, _ := errs.KindOf(err); authority != nil || kind != errs.KindStateConflict {
		t.Fatalf("socketless workload authorized for instance capture: %v, %v", authority, err)
	}
}
