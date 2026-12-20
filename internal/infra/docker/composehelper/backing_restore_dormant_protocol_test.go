package composehelper

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresDormantHelperRejectsRuntimeAndObservationDrift(t *testing.T) {
	request, observed := postgresDormantHelperFixture(t)
	framed, err := MarshalPostgresDormantHelperRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := readFrame(t.Context(), bytes.NewReader(framed))
	if err != nil {
		t.Fatal(err)
	}
	opened, err := openPostgresDormantPayload(payload, request.Input.VolumeRoot)
	if err != nil || opened.Input.Adopted != request.Input.Adopted || opened.ContainerID != request.ContainerID ||
		!opened.Deadline.Equal(
			request.Deadline,
		) || !bytes.Equal(opened.Input.RuntimeInput, request.Input.RuntimeInput) {
		t.Fatalf("helper request changed its adopted storage or sealed runtime: %v", err)
	}
	if _, err := openPostgresDormantPayload(payload, "/srv/unrelated-root"); err == nil {
		t.Fatal("helper accepted an environment outside the local root")
	}
	payload[len(payload)-1] ^= 0x80
	if _, err := openPostgresDormantPayload(payload, request.Input.VolumeRoot); err == nil {
		t.Fatal("helper accepted modified runtime bytes")
	}
	var response bytes.Buffer
	if err := writePostgresDormantHelperResponse(t.Context(), &response, request, observed); err != nil {
		t.Fatal(err)
	}
	actual, err := ReadPostgresDormantHelperResponse(t.Context(), &response, request)
	if err != nil || actual != observed {
		t.Fatalf("helper lost the exact observation: %+v %v", actual, err)
	}
	for _, variant := range []string{"container", "inode", "image"} {
		t.Run(variant, func(t *testing.T) {
			foreign := observed
			switch variant {
			case "container":
				foreign.ContainerID = strings.Repeat("d", 64)
			case "inode":
				foreign.DataInode++
			case "image":
				foreign.LocalImageID = "sha256:" + strings.Repeat("b", 64)
			}
			encoded, err := proto.Marshal(executionplan.EncodeDormantBackingCandidate(foreign))
			if err != nil {
				t.Fatal(err)
			}
			result, err := frame(encoded)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ReadPostgresDormantHelperResponse(t.Context(), bytes.NewReader(result), request); err == nil {
				t.Fatal("Agent accepted foreign dormant helper response")
			}
		})
	}
}

func postgresDormantHelperFixture(t *testing.T) (PostgresDormantHelperRequest, DormantPostgresRestore) {
	t.Helper()
	newReference := func() workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	}
	artifactRef, absence := newReference(), newReference()
	plan := backingchange.Plan{
		ID:             ids.New(ids.KindPlan),
		BackingProject: ids.New(ids.KindProject),
		Environment:    ids.New(ids.KindEnvironment),
		Service: ids.New(
			ids.KindService,
		),
		Mode:        backingchange.Direct,
		Operation:   backingchange.RestoreInstance,
		Maintenance: true,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		),
		RestoreArtifact: &artifactRef,
		PriorAbsence:    &absence,
		Consumers:       newReference(),
		CandidateVolume: ids.New(ids.KindVolume),
	}
	repository := "docker.io/library/postgres"
	image := repository + "@sha256:" + strings.Repeat("a", 64)
	tools := "registry.example.test/postgres-tools@sha256:" + strings.Repeat("d", 64)
	toolsDir, err := postgres16protocol.ToolsDirectory(tools)
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	socket := postgres16protocol.SocketVolume{EnvironmentID: plan.Environment, ServiceID: plan.Service}
	volume := "gp_vol_" + strings.ToLower(plan.CandidateVolume)
	key := "db-" + strings.ToLower(plan.CandidateVolume)
	canonical := []byte(fmt.Sprintf(`services:
  postgres:
    image: %s
    networks:
      zone:
        aliases: [%s]
    volumes:
      - {type: volume, source: %s, target: /var/lib/postgresql/data, volume: {nocopy: true}}
      - {type: volume, source: gp-postgres-socket, target: /var/run/postgresql, volume: {nocopy: true}}
      - {type: bind, source: %s, target: %s, read_only: true, bind: {create_host_path: false}}
networks:
  zone: {name: %s, external: true}
volumes:
  %s:
    name: %s
  gp-postgres-socket:
    name: %s
    driver: local
    labels:
      com.groundplane.managed: "true"
      com.groundplane.kind: postgres-backup-socket
      com.groundplane.environment-id: %s
      com.groundplane.service-id: %s
`, image, backingendpoint.New(plan.Service), key, toolsDir, postgres16protocol.HelperDirectoryPath,
		network, key, volume, socket.DockerName(), plan.Environment, plan.Service))
	service := &agentpb.ComposeService{ServiceId: plan.Service, ComposeName: "postgres", ExpectedReplicas: 1,
		ImageReference: image, ImageRepository: repository, ImageSelectedTag: "16-alpine", ImageOs: "linux", ImageArchitecture: "amd64",
		PostgresToolsImage: tools, ImageChildDigest: bytes.Repeat([]byte{0xaa}, 32), ImageIndexDigest: bytes.Repeat([]byte{0xbb}, 32),
		ImageConfigDigest: bytes.Repeat([]byte{0xcc}, 32)}
	labels := map[string]string{
		"com.groundplane.managed": "true", "com.groundplane.kind": "service", "com.groundplane.plan-id": plan.ID,
		"com.groundplane.render-generation": "1", "com.groundplane.service-id": plan.Service,
		"com.groundplane.project-id": plan.BackingProject, "com.groundplane.environment-id": plan.Environment,
		"com.groundplane.image-child-digest": "sha256:" + strings.Repeat(
			"a",
			64,
		), "com.groundplane.image-index-digest": "sha256:" + strings.Repeat("b", 64),
		"com.groundplane.image-config-digest": "sha256:" + strings.Repeat(
			"c",
			64,
		), "com.groundplane.image-platform": "linux/amd64",
	}
	for label, value := range labels {
		service.ExpectedLabels = append(service.ExpectedLabels, &agentpb.LabelPair{Key: label, Value: value})
	}
	sort.Slice(
		service.ExpectedLabels,
		func(i, j int) bool { return service.ExpectedLabels[i].Key < service.ExpectedLabels[j].Key },
	)
	digest := sha256.Sum256(canonical)
	artifact := &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig), OwnerId: plan.Environment,
		OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, ProjectName: socket.ProjectName(),
		AuthorizedVolumeDir: environmentpath.DefaultVolumeRoot + "/platform/" + plan.BackingProject + "/" + plan.Environment,
		CanonicalYaml:       canonical, YamlSha256: digest[:], Services: []*agentpb.ComposeService{service},
		Volumes: []*agentpb.ComposeVolume{{VolumeId: plan.CandidateVolume, ComposeName: key, DockerName: volume,
			ExpectedLabels: []*agentpb.LabelPair{{Key: "com.groundplane.environment-id", Value: plan.Environment},
				{Key: "com.groundplane.kind", Value: "volume"}, {Key: "com.groundplane.managed", Value: "true"}}}}}
	runtime, runtimeRef, err := executionplan.CaptureBackingInstanceRuntime(
		ids.New(ids.KindPlan),
		plan,
		&agentpb.BackingInstanceRuntime{
			RenderGeneration: 1, ImageReference: repository + ":16-alpine@sha256:" + strings.Repeat("a", 64),
			LocalImageIdSha256: service.ImageConfigDigest, Compose: artifact,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	plan.CandidateInput = runtimeRef
	adopted := pginstancebackup.RestoreCandidateTransfer{
		VolumeID:     plan.CandidateVolume,
		DockerVolume: volume,
		DataDevice:   17,
		DataInode:    29,
	}
	observed := DormantPostgresRestore{
		Input:          runtimeRef,
		ArtifactID:     artifact.ArtifactId,
		ContainerID:    strings.Repeat("f", 64),
		LocalImageID:   "sha256:" + strings.Repeat("c", 64),
		ConfigSHA256:   sha256.Sum256([]byte("resolved config")),
		DataVolumeID:   adopted.VolumeID,
		DataDockerName: adopted.DockerVolume,
		DataDevice:     adopted.DataDevice,
		DataInode:      adopted.DataInode,
	}
	return PostgresDormantHelperRequest{Input: DormantPostgresRestoreInput{Plan: plan, RuntimeInput: runtime,
		VolumeRoot: environmentpath.DefaultVolumeRoot, Adopted: adopted}, Deadline: time.Now().Add(time.Minute), ContainerID: observed.ContainerID}, observed
}
