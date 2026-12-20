package composehelper

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLDormantHelperBindsSealedRuntimeAndRecordedGeneration(t *testing.T) {
	request, observed := mysqlDormantHelperFixture(t)
	framed, err := MarshalMySQLDormantHelperRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := readFrame(t.Context(), bytes.NewReader(framed))
	if err != nil {
		t.Fatal(err)
	}
	opened, err := openMySQLDormantPayload(payload, request.Input.VolumeRoot)
	if err != nil || opened.Input.Adopted != request.Input.Adopted || opened.Recorded == nil ||
		*opened.Recorded != observed.Candidate || !bytes.Equal(opened.Input.RuntimeInput, request.Input.RuntimeInput) {
		t.Fatalf("helper request changed recorded generation or exact storage: %v", err)
	}
	if _, err := openMySQLDormantPayload(payload, "/srv/foreign"); err == nil {
		t.Fatal("helper accepted a volume root outside local configuration")
	}
	payload[len(payload)-1] ^= 0x80
	if _, err := openMySQLDormantPayload(payload, request.Input.VolumeRoot); err == nil {
		t.Fatal("helper accepted modified runtime bytes")
	}

	got, err := ReadMySQLDormantHelperResponse(
		t.Context(),
		bytes.NewReader(frameMySQLDormantTestObservation(t, observed)),
		request,
	)
	if err != nil || got != observed {
		t.Fatalf("Agent lost the exact candidate and binding: %v", err)
	}
	for _, drift := range []struct {
		name string
		edit func(*MySQLDormantObservation)
	}{
		{"substituted container", func(o *MySQLDormantObservation) {
			o.Candidate.ContainerID = strings.Repeat("3", 64)
			o.Binding.ContainerID = o.Candidate.ContainerID
		}},
		{"substituted adopted inode", func(o *MySQLDormantObservation) { o.Candidate.DataInode++ }},
		{"different compose config", func(o *MySQLDormantObservation) { o.Binding.ComposeConfigHash = strings.Repeat("a", 64) }},
		{"different consumer network", func(o *MySQLDormantObservation) { o.Binding.ConsumerNetwork = "other" }},
	} {
		t.Run(drift.name, func(t *testing.T) {
			changed := observed
			drift.edit(&changed)
			if _, err := ReadMySQLDormantHelperResponse(t.Context(),
				bytes.NewReader(frameMySQLDormantTestObservation(t, changed)), request); err == nil {
				t.Fatal("Agent accepted a substituted dormant generation")
			}
		})
	}
}

func frameMySQLDormantTestObservation(t *testing.T, observed MySQLDormantObservation) []byte {
	t.Helper()
	encoded, err := json.Marshal(observed)
	if err != nil {
		t.Fatal(err)
	}
	result, err := frame(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func mysqlDormantHelperFixture(t *testing.T) (MySQLDormantHelperRequest, MySQLDormantObservation) {
	t.Helper()
	prior, candidate := postgresDormantHelperFixture(t)
	plan := prior.Input.Plan
	runtime, err := executionplan.OpenBackingInstanceRuntime(prior.Input.RuntimeInput, plan)
	if err != nil {
		t.Fatal(err)
	}
	artifact, service := runtime.GetCompose(), runtime.GetCompose().GetServices()[0]
	volume := artifact.GetVolumes()[0]
	volumeDir, err := environmentpath.Derive(
		prior.Input.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	service.ComposeName = "mysql"
	service.ImageRepository, service.ImageSelectedTag = "docker.io/library/mysql", "8.4.13"
	service.ImageReference = service.ImageRepository + "@sha256:" + strings.Repeat("a", 64)
	service.PostgresToolsImage = ""
	runtime.ImageReference = service.ImageRepository + ":" + service.ImageSelectedTag + "@sha256:" + strings.Repeat(
		"a",
		64,
	)
	toolImageID := "sha256:" + strings.Repeat("d", 64)
	runtime.MysqlRestoreTool, err = executionplan.EncodeBackingInstanceMySQLTool(mysql84protocol.RestoreToolPin{
		HostID: ids.New(ids.KindHost), LocalImageID: toolImageID, Image: mysql84protocol.ReleaseImage{
			RepositoryDigest: "ghcr.io/test/mysql84-tools@sha256:" + strings.Repeat(
				"e",
				64,
			), ConfigDigest: toolImageID, Architecture: "amd64",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	runtime.MysqlServingRoot = &agentpb.BackingInstanceMySQLServingRoot{
		EntryId:             ids.New(ids.KindEnvEntry),
		GenerationId:        ids.New(ids.KindConfig),
		EncryptedGeneration: &agentpb.RevisionDigest{ModRevision: 7, Sha256: bytes.Repeat([]byte{0xac}, 32)},
	}
	destination := "secrets/.env." + plan.Environment
	runtime.Files = []*agentpb.MaterializeFile{
		{ArtifactId: artifact.GetArtifactId(), MaterializationId: artifact.GetArtifactId(),
			EnvironmentId: plan.Environment, Destination: destination, Mode: 0600, Length: 100, Sha256: bytes.Repeat([]byte{0xa1}, 32),
			OutputKind: agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV},
	}
	artifact.AuthorizedVolumeDir = volumeDir
	artifact.CanonicalYaml = []byte(fmt.Sprintf(`services:
  mysql:
    image: %s
    env_file: [%s]
    networks:
      zone:
        aliases: [%s]
    volumes:
      - {type: volume, source: %s, target: /var/lib/mysql, volume: {nocopy: true}}
networks:
  zone: {name: %s, external: true}
volumes:
  %s:
    name: %s
`, service.ImageReference, path.Join(volumeDir, destination), backingendpoint.New(plan.Service),
		volume.ComposeName, network, volume.ComposeName, volume.DockerName))
	sum := sha256.Sum256(artifact.CanonicalYaml)
	artifact.YamlSha256 = sum[:]
	candidateInput, inputRef, err := executionplan.CaptureBackingInstanceRuntime(ids.New(ids.KindPlan), plan, runtime)
	if err != nil {
		t.Fatal(err)
	}
	plan.CandidateInput, candidate.Input = inputRef, inputRef
	source := mysqlrestorecandidate.HandoffEvidence{Intent: mysqlrestorecandidate.HandoffIntent{
		Launch: mysqlrestorecandidate.Launch{ContainerID: strings.Repeat("1", 64)},
	}}
	adopted := mysqlrestorecandidate.StorageTransferEvidence{Intent: mysqlrestorecandidate.StorageTransferIntent{
		Target: mysqlrestorecandidate.StorageTarget{VolumeRoot: prior.Input.VolumeRoot, AuthorizedVolumeDir: volumeDir,
			BackingServiceID: plan.BackingProject, EnvironmentID: plan.Environment, CandidateVolumeID: plan.CandidateVolume,
			CandidateComposeKey: volume.GetComposeName(), MaxBytes: 120, MaxEntries: 10},
		Source: source, Device: candidate.DataDevice, Inode: candidate.DataInode},
		DockerVolume: volume.GetDockerName(), TreeSHA256: sha256.Sum256([]byte("exact stopped MySQL tree"))}
	request := MySQLDormantHelperRequest{Input: MySQLDormantRestoreInput{Plan: plan, RuntimeInput: candidateInput,
		VolumeRoot: prior.Input.VolumeRoot, Adopted: adopted, Origin: mysqlrestorecandidate.Request{
			TaskID: ids.New(ids.KindTask), AttemptID: ids.New(ids.KindAttempt), ServiceID: plan.Service,
			PointID: plan.RecoveryPoint, ImageReference: runtime.ImageReference, ImageID: candidate.LocalImageID,
			ExpectedCatalogInventorySHA256: strings.Repeat("b", 64),
		}}, Deadline: prior.Deadline, Recorded: &candidate}
	observed := MySQLDormantObservation{Candidate: candidate, Binding: mysqlrestorecandidate.DormantManagedStorage{
		ContainerID: candidate.ContainerID, PlanID: plan.ID, ComposeProject: artifact.ProjectName,
		ComposeService: service.ComposeName, ConsumerNetwork: network, ConsumerNetworkID: strings.Repeat("2", 64),
		ConfigImage: service.ImageReference, RenderGeneration: runtime.RenderGeneration,
		ComposeConfigHash: hex.EncodeToString(candidate.ConfigSHA256[:]),
	}}
	return request, observed
}
