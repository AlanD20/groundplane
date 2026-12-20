package executionplan

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// QA BAK-22/24. Capture must derive the non-default volume key from actual
// applied storage and deliver only identities to the write-fence executor.
func TestBackingInstancePredecessorBindsExactAppliedStorageAndScope(t *testing.T) {
	capture, plan := directPredecessorFixture(t)
	root := environmentpath.DefaultVolumeRoot
	raw, reference, err := CaptureBackingInstancePredecessor(ids.New(ids.KindPlan), root, capture)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("TEST_PRIVATE_SENTINEL")) || bytes.Contains(raw, capture.Applied.CanonicalYaml) {
		t.Fatal("predecessor proof carried applied configuration rather than its digest")
	}
	plan.PriorRuntime = &reference
	proof, err := OpenBackingInstancePredecessor(raw, plan, capture.HostID, root)
	if err != nil {
		t.Fatal(err)
	}
	wantedTarget := capture.Target
	wantedTarget.DataVolumeKey = "retained-data-immutable"
	if proof.Target != wantedTarget || proof.AppliedArtifactID != capture.Applied.ArtifactId ||
		proof.ConsumerNetworkID != capture.ConsumerNetworkID || proof.ServingRevision != capture.ServingRevision {
		t.Fatalf("applicable predecessor proof lost runtime or storage identity: %+v", proof)
	}
	directory, err := proof.DataDirectory(root)
	if err != nil || directory != path.Join(capture.Applied.AuthorizedVolumeDir, wantedTarget.DataVolumeKey) {
		t.Fatalf("prior data directory = %q, %v", directory, err)
	}
	for _, test := range []struct {
		name string
		raw  []byte
		plan backingchange.Plan
		host string
		root string
	}{
		{name: "missing proof", plan: plan, host: capture.HostID, root: root},
		{name: "altered container", raw: bytes.Replace(raw, []byte(capture.Target.ContainerID), []byte(strings.Repeat("d", 64)), 1), plan: plan, host: capture.HostID, root: root},
		{name: "foreign host", raw: raw, plan: plan, host: ids.New(ids.KindHost), root: root},
		{name: "foreign root", raw: raw, plan: plan, host: capture.HostID, root: "/other/backing/root"},
		{name: "foreign scope", raw: raw, plan: func() backingchange.Plan {
			other := plan
			other.Environment = ids.New(ids.KindEnvironment)
			return other
		}(), host: capture.HostID, root: root},
		{name: "different volume in plan", raw: raw, plan: func() backingchange.Plan {
			other := plan
			other.PriorVolume = ids.New(ids.KindVolume)
			return other
		}(), host: capture.HostID, root: root},
	} {
		t.Run(test.name, func(t *testing.T) {
			if result, err := OpenBackingInstancePredecessor(test.raw, test.plan, test.host, test.root); err == nil ||
				result.Target.ContainerID != "" {
				t.Fatalf("altered or missing authority opened a fence target: %+v, %v", result, err)
			}
		})
	}
}

// QA BAK-22/24. Predictable old Compose names, stale images and altered data
// binds cannot substitute for the mount and service in the applied artifact.
func TestCaptureBackingInstancePredecessorRejectsMissingOrChangedPrerequisites(t *testing.T) {
	for _, test := range []struct {
		name   string
		modify func(*BackingInstancePredecessorCapture)
	}{
		{"missing applied artifact", func(input *BackingInstancePredecessorCapture) { input.Applied = nil }},
		{"missing serving revision", func(input *BackingInstancePredecessorCapture) { input.ServingRevision = 0 }},
		{"guessed old data key", func(input *BackingInstancePredecessorCapture) { input.Target.DataVolumeKey = "data" }},
		{"different prior image", func(input *BackingInstancePredecessorCapture) {
			input.Target.ImageID = "sha256:" + strings.Repeat("c", 64)
		}},
		{"different restart policy", func(input *BackingInstancePredecessorCapture) { input.Target.RestartPolicy.Name = "always" }},
		{"foreign consumer network", func(input *BackingInstancePredecessorCapture) { input.ConsumerNetworkID = ids.New(ids.KindNetwork) }},
		{"changed volume bind", func(input *BackingInstancePredecessorCapture) {
			input.Applied.CanonicalYaml = bytes.Replace(input.Applied.CanonicalYaml, []byte("device: "+input.Applied.AuthorizedVolumeDir), []byte("device: /tmp"), 1)
			digest := sha256.Sum256(input.Applied.CanonicalYaml)
			input.Applied.YamlSha256 = digest[:]
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			capture, _ := directPredecessorFixture(t)
			test.modify(&capture)
			if raw, reference, err := CaptureBackingInstancePredecessor(ids.New(ids.KindPlan), environmentpath.DefaultVolumeRoot, capture); err == nil ||
				raw != nil ||
				reference.ID != "" {
				t.Fatalf("invalid predecessor proof reached review: %+v, %v", reference, err)
			}
		})
	}
}

func directPredecessorFixture(t *testing.T) (BackingInstancePredecessorCapture, backingchange.Plan) {
	t.Helper()
	at := time.Date(2026, 12, 6, 19, 0, 0, 123, time.UTC)
	newID := func(kind ids.Kind, seed int64) string { return ids.NewAt(kind, at, seed) }
	target := backingchange.FenceTarget{
		Engine: backingchange.MySQL, ContainerID: strings.Repeat("a", 64), ImageID: "sha256:" + strings.Repeat("b", 64), StartedAt: at,
		ProjectID: newID(
			ids.KindProject,
			1,
		), EnvironmentID: newID(ids.KindEnvironment, 2), ServiceID: newID(ids.KindService, 3),
		ComposeName: "legacy-db", AppliedPlanID: newID(ids.KindPlan, 4), RenderGeneration: 7, DataVolumeID: newID(ids.KindVolume, 5),
		RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"},
	}
	networkID := newID(ids.KindNetwork, 6)
	dockerNetwork, err := networkname.New(networkID)
	if err != nil {
		t.Fatal(err)
	}
	directory, err := environmentpath.Derive(environmentpath.DefaultVolumeRoot, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindBacking, ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID,
	})
	if err != nil {
		t.Fatal(err)
	}
	physicalVolume := "gp_vol_" + strings.ToLower(target.DataVolumeID)
	yaml := []byte(fmt.Sprintf(`services:
  legacy-db:
    image: %s
    restart: unless-stopped
    environment:
      TEST_PRIVATE_SENTINEL: confidential-test-value
    networks:
      backing:
        aliases:
          - %s
    volumes:
      - type: volume
        source: retained-data-immutable
        target: /var/lib/mysql
networks:
  backing:
    external: true
    name: %s
volumes:
  retained-data-immutable:
    name: %s
    driver: local
    driver_opts:
      type: none
      o: bind
      device: %s/retained-data-immutable
`, target.ImageID, backingendpoint.New(target.ServiceID), dockerNetwork, physicalVolume, directory))
	digest := sha256.Sum256(yaml)
	artifact := &agentpb.ComposeArtifact{
		ArtifactId: newID(
			ids.KindConfig,
			7,
		), OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, OwnerId: target.EnvironmentID,
		ProjectName: "gp-" + strings.ToLower(
			target.EnvironmentID,
		), AuthorizedVolumeDir: directory, CanonicalYaml: yaml, YamlSha256: digest[:],
		Services: []*agentpb.ComposeService{{
			ServiceId: target.ServiceID, ComposeName: target.ComposeName, ExpectedReplicas: 1, ImageReference: target.ImageID,
			ExpectedLabels: []*agentpb.LabelPair{
				{
					Key:   labelEnvironmentID,
					Value: target.EnvironmentID,
				}, {Key: labelKind, Value: "service"}, {Key: labelManaged, Value: "true"},
				{Key: labelPlanID, Value: target.AppliedPlanID}, {Key: labelProjectID, Value: target.ProjectID},
				{Key: labelRenderGen, Value: "7"}, {Key: labelServiceID, Value: target.ServiceID},
			},
		}},
		Volumes: []*agentpb.ComposeVolume{{
			VolumeId: target.DataVolumeID, ComposeName: "retained-data-immutable", DockerName: physicalVolume,
			ExpectedLabels: []*agentpb.LabelPair{
				{Key: labelEnvironmentID, Value: target.EnvironmentID}, {Key: labelKind, Value: "volume"},
				{Key: labelManaged, Value: "true"}, {Key: labelProjectID, Value: target.ProjectID},
			},
		}},
	}
	plan := backingchange.Plan{
		ID: newID(
			ids.KindPlan,
			8,
		), BackingProject: target.ProjectID, Environment: target.EnvironmentID, Service: target.ServiceID,
		Operation: backingchange.RestoreInstance, Mode: backingchange.Direct, Maintenance: true,
		RecoveryPoint: newID(
			ids.KindRecoveryPoint,
			9,
		), PriorVolume: target.DataVolumeID, CandidateVolume: newID(ids.KindVolume, 10),
		CandidateInput:  workexecution.Input{ID: newID(ids.KindPlan, 11), SHA256: strings.Repeat("c", 64)},
		Consumers:       workexecution.Input{ID: newID(ids.KindPlan, 12), SHA256: strings.Repeat("d", 64)},
		RestoreArtifact: &workexecution.Input{ID: newID(ids.KindPlan, 13), SHA256: strings.Repeat("e", 64)},
	}
	return BackingInstancePredecessorCapture{
		Target:            target,
		HostID:            newID(ids.KindHost, 14),
		ServingRevision:   42,
		ConsumerNetworkID: networkID,
		Applied:           artifact,
	}, plan
}
