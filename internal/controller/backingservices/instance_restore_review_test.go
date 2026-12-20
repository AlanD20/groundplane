package backingservices

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/adapters/mysql"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backup"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

func TestInstanceRestoreReviewSealsDirectReplacementAndRejectsChangedApproval(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "mysql")
	svc, err := NewInstanceRestoreReviewService(fixture, fixture.reviewRuntime, fixture.reviewMySQLTool)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.ConfigureMySQLServingRootReview(fixture.reviewMySQLServingRoot); err != nil {
		t.Fatal(err)
	}
	request := InstanceRestoreReviewRequest{BackingProjectID: fixture.selection.Owner.ProjectID,
		RecoveryPointID: fixture.selection.Point.Record.ID, UsesOldIdentity: true}
	review, err := svc.Review(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	request.ReviewID = review.Plan.ID
	confirmed, err := svc.Confirm(t.Context(), request, review.Approval)
	if err != nil || confirmed.Approval != review.Approval || !bytes.Equal(confirmed.Runtime, review.Runtime) ||
		!bytes.Equal(confirmed.PriorRuntime, fixture.predecessor.RuntimeBytes) || len(review.Conditions) != 4 ||
		!slices.Contains(review.Conditions, keyvalue.Condition{Key: imagefence.Key, ModRevision: 7}) {
		t.Fatalf("confirm reviewed replacement = %#v, %v", confirmed.Approval, err)
	}
	if review.Summary.PrimaryAbsent || !review.Summary.Maintenance ||
		review.Summary.PriorVolumeID != fixture.profile.Service.Mounts[0].Volume ||
		review.Summary.CandidateVolumeID == review.Summary.PriorVolumeID ||
		len(review.Summary.AffectedConsumers) != 1 ||
		review.Summary.AffectedConsumers[0].AttachID != fixture.selection.Consumers[0].AttachID {
		t.Fatalf("incorrect reviewed operation: %#v", review.Summary)
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(review.Runtime, review.Plan)
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := executionplan.DecodeBackingInstanceMySQLTool(runtime.GetMysqlRestoreTool())
	if err != nil || pinned.HostID != fixture.predecessor.HostID || pinned.Image != fixture.toolImage ||
		pinned.LocalImageID != fixture.toolImage.ConfigDigest {
		t.Fatalf("approved runtime lost its exact MySQL Shell selection: %+v, %v", pinned, err)
	}
	if err := executionplan.ValidateBackingInstanceRuntimeHost(runtime, ids.New(ids.KindHost)); err == nil {
		t.Fatal("approved runtime accepted placement on another Host")
	}
	if !proto.Equal(runtime.GetMysqlServingRoot(), fixture.rootPin) {
		t.Fatal("approved runtime lost its serving root generation")
	}
	rootBefore := proto.CloneOf(fixture.rootPin)
	fixture.rootPin.GenerationId = ids.New(ids.KindConfig)
	if _, err := svc.Confirm(t.Context(), request, review.Approval); !errors.Is(
		err,
		errs.New(errs.KindStateConflict, ""),
	) {
		t.Fatalf("approval accepted replacement serving root generation: %v", err)
	}
	fixture.rootPin = rootBefore
	rebound := proto.CloneOf(runtime)
	destination := runtime.GetFiles()[0].GetDestination()
	rebound.Compose.CanonicalYaml = bytes.Replace(
		rebound.Compose.CanonicalYaml,
		[]byte(destination),
		[]byte(destination+".foreign"),
		1,
	)
	if bytes.Equal(rebound.Compose.CanonicalYaml, runtime.Compose.CanonicalYaml) {
		t.Fatal("review fixture did not mount the acknowledged root file")
	}
	fileBinding := sha256.Sum256(rebound.Compose.CanonicalYaml)
	rebound.Compose.YamlSha256 = fileBinding[:]
	if _, _, err := executionplan.CaptureBackingInstanceRuntime(review.Plan.CandidateInput.ID, review.Plan, rebound); err == nil {
		t.Fatal("MySQL review accepted a serving runtime using a different root file")
	}
	missing := proto.CloneOf(runtime)
	missing.MysqlRestoreTool = nil
	if _, _, err := executionplan.CaptureBackingInstanceRuntime(review.Plan.CandidateInput.ID, review.Plan, missing); err == nil {
		t.Fatal("MySQL replacement captured without an authenticated tool")
	}
	mismatched := proto.CloneOf(runtime)
	mismatched.MysqlRestoreTool.Architecture = "arm64"
	if _, _, err := executionplan.CaptureBackingInstanceRuntime(review.Plan.CandidateInput.ID, review.Plan, mismatched); err == nil {
		t.Fatal("MySQL runtime accepted a toolbox built for another platform")
	}
	previousTool := fixture.toolImage
	fixture.toolImage.RepositoryDigest = "ghcr.io/test/mysql84-tools@sha256:" + strings.Repeat("7", 64)
	if _, err := svc.Confirm(t.Context(), request, review.Approval); !errors.Is(
		err,
		errs.New(errs.KindStateConflict, ""),
	) {
		t.Fatalf("approval accepted a changed MySQL Shell release: %v", err)
	}
	fixture.toolImage = previousTool
	var document struct {
		Services map[string]struct {
			Image      string  `yaml:"image"`
			PullPolicy string  `yaml:"pull_policy"`
			CPUS       float64 `yaml:"cpus"`
			MemLimit   string  `yaml:"mem_limit"`
			Volumes    []struct {
				Source string `yaml:"source"`
			} `yaml:"volumes"`
		} `yaml:"services"`
		Volumes map[string]struct {
			Name string `yaml:"name"`
		} `yaml:"volumes"`
		Networks map[string]struct {
			External bool `yaml:"external"`
		} `yaml:"networks"`
	}
	if err := yaml.Unmarshal(runtime.Compose.CanonicalYaml, &document); err != nil {
		t.Fatal(err)
	}
	workload := document.Services[runtime.Compose.Services[0].ComposeName]
	if workload.Image != fixture.profile.Image.Reference() || workload.PullPolicy != "never" ||
		workload.CPUS != 1.5 || workload.MemLimit != "536870912" || len(workload.Volumes) != 1 ||
		document.Volumes[workload.Volumes[0].Source].Name != "gp_vol_"+strings.ToLower(review.Plan.CandidateVolume) ||
		!document.Networks[fixture.profile.Zone.Name].External || runtime.Compose.Services[0].GetImageSelectedTag() != "8.4.10" {
		t.Fatalf("serving artifact lost reviewed settings or isolated storage: %#v", workload)
	}
	fixture.profile.Service.Resources.Mem = "1g"
	if _, err := svc.Confirm(t.Context(), request, review.Approval); !errors.Is(
		err,
		errs.New(errs.KindStateConflict, ""),
	) {
		t.Fatalf("approval accepted a changed runtime: %v", err)
	}
	fixture.profile.Service.Resources.Mem = "512m"
	prior := fixture.predecessor
	fixture.predecessor.RuntimeBytes = append(bytes.Clone(prior.RuntimeBytes), ' ')
	if _, err := svc.Confirm(t.Context(), request, review.Approval); !errors.Is(
		err,
		errs.New(errs.KindStateConflict, ""),
	) {
		t.Fatalf("approval accepted changed predecessor bytes: %v", err)
	}
	fixture.predecessor = prior
	fixture.selection.Consumers[0].CredentialRevision++
	if _, err := svc.Confirm(t.Context(), request, review.Approval); !errors.Is(
		err,
		errs.New(errs.KindStateConflict, ""),
	) {
		t.Fatalf("approval accepted a changed consumer generation: %v", err)
	}
}

func TestInstanceRestoreReviewRequiresExactAbsenceProof(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "mysql")
	svc, err := NewInstanceRestoreReviewService(fixture, fixture.reviewRuntime, fixture.reviewMySQLTool)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.ConfigureMySQLServingRootReview(fixture.reviewMySQLServingRoot); err != nil {
		t.Fatal(err)
	}
	request := InstanceRestoreReviewRequest{BackingProjectID: fixture.selection.Owner.ProjectID,
		RecoveryPointID: fixture.selection.Point.Record.ID, UsesOldIdentity: true}
	fixture.predecessor = InstanceRestorePredecessor{}
	if _, err := svc.Review(t.Context(), request); err == nil {
		t.Fatal("review treated missing runtime authority as proof of absence")
	}
	owner := fixture.selection.Owner
	volume := fixture.profile.Service.Mounts[0].Volume
	proof := change.DirectPredecessorAbsence{HostID: ids.New(ids.KindHost), ProjectID: owner.ProjectID,
		EnvironmentID: owner.EnvironmentID, ServiceID: owner.ServiceID, ConsumerNetworkID: owner.BackingNetworkID,
		AuthorizedVolumeDirectory: owner.Environment.VolumeDir,
		RetainedVolume:            &change.RetainedPredecessorVolume{ID: volume, Key: "old-data"}}
	seal := func(proof change.DirectPredecessorAbsence) {
		t.Helper()
		encoded, reference, err := executionplan.CaptureBackingInstanceAbsence(instanceRestoreReviewFixtureRef("e").ID,
			environmentpath.DefaultVolumeRoot, proof)
		if err != nil {
			t.Fatal(err)
		}
		fixture.predecessor = InstanceRestorePredecessor{
			Absence:      &reference,
			AbsenceBytes: encoded,
			HostID:       proof.HostID,
			Volume:       volume,
		}
	}
	seal(proof)
	if _, err := svc.Review(t.Context(), request); !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
		t.Fatalf("review accepted a retained volume outside durable ownership: %v", err)
	}
	fixture.selection.Owner.Volumes = []environmentprojection.EnvironmentVolumeIdentity{{ID: volume, Key: "old-data"}}
	review, err := svc.Review(t.Context(), request)
	if err != nil || !review.Summary.PrimaryAbsent || review.Plan.PriorRuntime != nil ||
		review.Plan.PriorAbsence == nil || *review.Plan.PriorAbsence != *fixture.predecessor.Absence ||
		review.Plan.PriorVolume != volume || review.Plan.CandidateVolume == volume ||
		!bytes.Equal(review.PriorAbsence, fixture.predecessor.AbsenceBytes) {
		t.Fatalf("review did not record explicit absence: %#v, %v", review.Plan, err)
	}
	proof.ConsumerDockerID = strings.Repeat("f", 64)
	seal(proof)
	request.ReviewID = review.Plan.ID
	if _, err := svc.Confirm(t.Context(), request, review.Approval); !errors.Is(
		err,
		errs.New(errs.KindStateConflict, ""),
	) {
		t.Fatalf("approval accepted different absence evidence: %v", err)
	}
	proof.RetainedVolume.Key = managedBackingVolumeKey(review.Plan.CandidateVolume)
	fixture.selection.Owner.Volumes[0].Key = proof.RetainedVolume.Key
	seal(proof)
	if _, err := svc.Review(t.Context(), request); !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
		t.Fatalf("review reused the retained predecessor volume key: %v", err)
	}
}

func TestInstanceRestoreReviewSealsIsolatedPostgresSocket(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "postgres")
	svc, err := NewInstanceRestoreReviewService(fixture, fixture.reviewRuntime, nil)
	if err != nil {
		t.Fatal(err)
	}
	review, err := svc.Review(
		t.Context(),
		InstanceRestoreReviewRequest{BackingProjectID: fixture.selection.Owner.ProjectID,
			RecoveryPointID: fixture.selection.Point.Record.ID, UsesOldIdentity: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(review.Runtime, review.Plan)
	if err != nil {
		t.Fatal(err)
	}
	volume, err := postgres16protocol.SelectSocketVolume(runtime.Compose, runtime.Compose.Services[0])
	if err != nil || volume == nil || volume.DataVolumeID != review.Plan.CandidateVolume {
		t.Fatalf("replacement does not own its dedicated socket volume: %#v, %v", volume, err)
	}
	if runtime.GetMysqlRestoreTool() != nil {
		t.Fatal("PostgreSQL replacement acquired a MySQL restore tool")
	}
	tool, err := fixture.reviewMySQLTool(t.Context(), fixture.selection.Owner.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	runtime.MysqlRestoreTool, err = executionplan.EncodeBackingInstanceMySQLTool(tool.Pin)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := executionplan.CaptureBackingInstanceRuntime(review.Plan.CandidateInput.ID, review.Plan, runtime); err == nil {
		t.Fatal("PostgreSQL runtime accepted a MySQL tool authority")
	}
}

type instanceRestoreReviewFixture struct {
	selection   backupplanning.InstanceRestoreSelection
	profile     InstanceRestoreDirectProfile
	predecessor InstanceRestorePredecessor
	toolImage   mysql84protocol.ReleaseImage
	rootPin     *agentpb.BackingInstanceMySQLServingRoot
}

func (fixture *instanceRestoreReviewFixture) reviewMySQLServingRoot(_ context.Context,
	runtime *agentpb.BackingInstanceRuntime, revision int64,
) (*agentpb.BackingInstanceMySQLServingRoot, []keyvalue.Condition, error) {
	if revision != fixture.selection.Owner.ReadRevision || len(runtime.GetFiles()) != 1 {
		return nil, nil, errs.New(errs.KindStateConflict, "fixture serving root source changed")
	}
	return proto.CloneOf(fixture.rootPin), []keyvalue.Condition{{Key: "/test/mysql-serving-root", ModRevision: 6}}, nil
}

func (fixture *instanceRestoreReviewFixture) reviewMySQLTool(
	_ context.Context,
	revision int64,
) (backup.MySQLShellSelection, error) {
	if revision != fixture.selection.Owner.ReadRevision {
		return backup.MySQLShellSelection{}, errs.New(errs.KindStateConflict, "fixture tool revision changed")
	}
	return backup.MySQLShellSelection{
		Pin: mysql84protocol.RestoreToolPin{HostID: fixture.predecessor.HostID, Image: fixture.toolImage,
			LocalImageID: fixture.toolImage.ConfigDigest},
		Conditions: []keyvalue.Condition{{Key: imagefence.Key, ModRevision: 7}},
	}, nil
}

func (fixture *instanceRestoreReviewFixture) PrepareInstanceRestoreSelection(
	_ context.Context, input backupplanning.InstanceRestoreSelectionInput,
) (backupplanning.InstanceRestoreSelection, error) {
	if input.BackingProjectID != fixture.selection.Owner.ProjectID ||
		input.RecoveryPointID != fixture.selection.Point.Record.ID ||
		!input.UsesOldIdentity {
		return backupplanning.InstanceRestoreSelection{}, errs.New(errs.KindStateConflict, "fixture selection changed")
	}
	return fixture.selection, nil
}

func (fixture *instanceRestoreReviewFixture) reviewRuntime(
	_ context.Context,
	request InstanceRestoreRuntimeRequest,
) (InstanceRestoreRuntimeReview, error) {
	profile := fixture.profile
	profile.Files = testInstanceRestoreReviewFiles(request)
	compose, err := RenderDirectInstanceRestoreCompose(request, profile)
	return InstanceRestoreRuntimeReview{ProjectID: request.Owner.ProjectID, ReadRevision: request.Owner.ReadRevision,
		Mode: change.Direct, Maintenance: true, Predecessor: fixture.predecessor, Compose: compose,
		Conditions: []keyvalue.Condition{{Key: "/test/backing-runtime", ModRevision: 3}}}, err
}

func testInstanceRestoreReviewFiles(request InstanceRestoreRuntimeRequest) []*agentpb.MaterializeFile {
	return []*agentpb.MaterializeFile{{
		ArtifactId: request.CandidateArtifactID, MaterializationId: request.CandidateArtifactID,
		EnvironmentId: request.Owner.EnvironmentID, Destination: environmentfile.EnvFileName(request.Owner.EnvironmentID),
		OutputKind: agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV,
		Mode:       uint32(entrymaterialization.ModePrivate), Length: 100, Sha256: bytes.Repeat([]byte{0xaa}, 32),
	}}
}

func newInstanceRestoreReviewFixture(t *testing.T, engine string) *instanceRestoreReviewFixture {
	t.Helper()
	if _, registered := adapters.Get("mysql"); !registered {
		mysql.Register()
	}
	registerAdapters()
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	project := ids.NewAt(ids.KindProject, at, 1)
	environment := ids.NewAt(ids.KindEnvironment, at, 2)
	service := ids.NewAt(ids.KindService, at, 3)
	zone := ids.NewAt(ids.KindNetwork, at, 4)
	volume := ids.NewAt(ids.KindVolume, at, 5)
	point, source := ids.NewAt(ids.KindRecoveryPoint, at, 6), ids.NewAt(ids.KindBackupSource, at, 7)
	owner := backingrecords.BackupOwner{Record: backingrecords.Record{ProjectID: project, EnvironmentID: environment,
		ServiceID: service, BackingNetworkID: zone}, Environment: hierarchy.EnvironmentRecord{ID: environment,
		ProjectID: project, VolumeDir: filepath.Join(environmentpath.DefaultVolumeRoot, "platform", project, environment)},
		Adapter: engine, AdapterVersion: "8.4", ReadRevision: 9}
	fixture := &instanceRestoreReviewFixture{
		toolImage: mysql84protocol.ReleaseImage{Architecture: "amd64",
			RepositoryDigest: "ghcr.io/test/mysql84-tools@sha256:" + strings.Repeat("8", 64),
			ConfigDigest:     "sha256:" + strings.Repeat("9", 64)},
		selection: backupplanning.InstanceRestoreSelection{
			Owner: owner, Conditions: []keyvalue.Condition{{Key: "/test/backing-owner", ModRevision: 3}},
			Point: keyvalue.Versioned[backupruntime.BackupRecoveryPointRecord]{
				Record: backupruntime.BackupRecoveryPointRecord{
					BackupRecoveryPointSnapshot: backupruntime.BackupRecoveryPointSnapshot{
						BackupRecoveryPointTargetSnapshot: backupruntime.BackupRecoveryPointTargetSnapshot{
							ID: point, SourceFormat: backupruntime.BackupRuntimeFormatMySQLInstance,
						},
					},
				}, Revision: 7, ReadRevision: 9,
			},
			Artifact: instanceRestoreReviewFixtureArtifact(owner, source, point, ids.NewAt(ids.KindConnector, at, 8)),
			Consumers: []backupplanning.InstanceRestoreConsumer{{AttachID: ids.NewAt(ids.KindAttach, at, 9),
				ServiceID: ids.NewAt(ids.KindService, at, 10), CredentialRevision: 14}},
		},
		profile: InstanceRestoreDirectProfile{
			Service: core.Service{ID: service, Adapter: engine, AdapterVersion: "8.4",
				Zones: []string{
					"backing",
				}, Replicas: 1, Mounts: []core.Mount{{Volume: volume, Mount: "/var/lib/mysql"}},
				Healthcheck: core.Healthcheck{Test: []string{"CMD", "mysqladmin", "ping"}, Timeout: "3s"},
				Resources: core.Resources{
					Mem:  "512m",
					CPUs: 1.5,
				}, Restart: "unless-stopped", Expose: []string{"3306"}},
			Zone: core.Zone{
				ID:        zone,
				Name:      "backing",
				OwnerID:   project,
				OwnerKind: core.ZoneOwnerBackingProject,
				Subnet:    "172.30.0.0/24",
			},
			Image: composerender.BackingRuntimeImage{
				ServiceID:   service,
				Repository:  "docker.io/library/mysql",
				SelectedTag: "8.4.10",
				IndexDigest: strings.Repeat(
					"a",
					64,
				),
				ChildDigest:  strings.Repeat("b", 64),
				ConfigDigest: strings.Repeat("c", 64),
				Architecture: "amd64",
			},
			LocalImageID: "sha256:" + strings.Repeat("c", 64), RenderGeneration: 2,
		},
	}
	if engine == "postgres" {
		fixture.selection.Owner.AdapterVersion = "16"
		fixture.selection.Point.Record.SourceFormat = backupruntime.BackupRuntimeFormatPostgresInstance
		archive := fixture.selection.Artifact.Archive
		archive.Format = agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1
		archive.SourceServerVersion, archive.BackupToolVersion = "16.13", "16.13"
		fixture.profile.Service.AdapterVersion = "16"
		fixture.profile.Service.Mounts[0].Mount = "/var/lib/postgresql/data"
		fixture.profile.Service.Healthcheck.Test = []string{"CMD", "pg_isready"}
		fixture.profile.Service.Expose = []string{"5432"}
		fixture.profile.Image.Repository, fixture.profile.Image.SelectedTag = "docker.io/library/postgres", "16.13-alpine"
		fixture.profile.PostgresToolsImage = "ghcr.io/aland20/groundplane-postgres-tools@sha256:" + strings.Repeat(
			"d",
			64,
		)
	}
	fixture.predecessor = testInstanceRestoreReviewPredecessor(t, fixture, at)
	fixture.rootPin = &agentpb.BackingInstanceMySQLServingRoot{
		EntryId:             ids.New(ids.KindEnvEntry),
		GenerationId:        ids.New(ids.KindConfig),
		EncryptedGeneration: &agentpb.RevisionDigest{ModRevision: 6, Sha256: bytes.Repeat([]byte{0xac}, 32)},
	}
	return fixture
}

func testInstanceRestoreReviewPredecessor(
	t *testing.T,
	fixture *instanceRestoreReviewFixture,
	at time.Time,
) InstanceRestorePredecessor {
	t.Helper()
	profile, owner := fixture.profile, fixture.selection.Owner
	profile.Service.Mounts = append([]core.Mount(nil), profile.Service.Mounts...)
	priorVolume := profile.Service.Mounts[0].Volume
	profile.Service.Mounts[0].Volume = ids.NewAt(ids.KindVolume, at, 13)
	request := InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.NewAt(ids.KindPlan, at, 14),
		CandidateVolumeID: priorVolume, CandidateArtifactID: ids.NewAt(ids.KindConfig, at, 15)}
	profile.Files = testInstanceRestoreReviewFiles(request)
	runtime, err := RenderDirectInstanceRestoreCompose(request, profile)
	if err != nil {
		t.Fatal(err)
	}
	host := ids.NewAt(ids.KindHost, at, 16)
	encoded, proof, err := executionplan.CaptureBackingInstancePredecessor(
		ids.NewAt(ids.KindPlan, at, 17),
		environmentpath.DefaultVolumeRoot,
		executionplan.BackingInstancePredecessorCapture{
			Target: change.FenceTarget{Engine: change.DatabaseEngine(owner.Adapter),
				ContainerID: strings.Repeat("d", 64), ImageID: profile.LocalImageID, StartedAt: at,
				ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID, ServiceID: owner.ServiceID,
				ComposeName: runtime.Compose.Services[0].ComposeName, AppliedPlanID: request.ReviewID, DataVolumeID: priorVolume,
				RenderGeneration: profile.RenderGeneration, RestartPolicy: change.RestartPolicy{Name: profile.Service.Restart}},
			Applied:           runtime.Compose,
			HostID:            host,
			ServingRevision:   4,
			ConsumerNetworkID: owner.BackingNetworkID,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return InstanceRestorePredecessor{Runtime: &proof, RuntimeBytes: encoded, HostID: host, Volume: priorVolume}
}

func instanceRestoreReviewFixtureArtifact(
	owner backingrecords.BackupOwner,
	source, point, connector string,
) *agentpb.BackupInstanceRestoreArtifact {
	revision := &agentpb.RevisionDigest{ModRevision: 7, Sha256: bytes.Repeat([]byte{0x11}, 32)}
	return &agentpb.BackupInstanceRestoreArtifact{BackingProjectId: owner.ProjectID, EnvironmentId: owner.EnvironmentID,
		BackingServiceId: owner.ServiceID, SourceId: source, PointId: point, PointModRevision: 7,
		Object: &agentpb.BackupObjectIdentity{Connector: &agentpb.BackupConnectorAuthority{
			ConnectorId: connector, Connector: revision, CanonicalEndpointUrl: "https://s3.example.test", Region: "us-east-1",
			PathStyle: proto.Bool(true), Prefix: "backup/", AccessKeySlotId: "access", SecretKeySlotId: "secret",
			AccessKeySlot: revision, SecretKeySlot: revision}, Bucket: "groundplane-backups",
			ObjectKey: "backup/" + owner.EnvironmentID + "/" + source + "/" + point + "/artifact.bin",
			Discriminator: &agentpb.BackupObjectIdentity_VersionId{
				VersionId: &agentpb.BackupS3VersionId{Value: "version-1"},
			}},
		ExpectedEvidence: &agentpb.BackupArtifactEvidence{
			SourceSizeBytes: 4096,
			StoredSizeBytes: instanceRestoreTestStoredBytes(4096),
			SourceSha256:    bytes.Repeat([]byte{0x55}, 32),
			StoredSha256:    bytes.Repeat([]byte{0x66}, 32),
		},
		Encryption: &agentpb.BackupEncryptionAuthority{Kind: agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE,
			KeyEra: proto.Uint64(
				1,
			), SecretSlotId: backupsecret.OperatorOldAgeIdentitySlotID, RecipientSha256: bytes.Repeat([]byte{0x77}, 32)},
		Archive: &agentpb.BackupInstanceArchiveEvidence{
			Format:                 agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1,
			AdapterContractVersion: backupobject.InstanceAdapterContractVersion,
			SourceServerVersion:    "8.4.10",
			BackupToolVersion:      "8.4.10",
			CatalogInventorySha256: bytes.Repeat(
				[]byte{0x22},
				32,
			),
			ContentManifestSha256: bytes.Repeat([]byte{0x33}, 32),
			FullTreeSha256:        bytes.Repeat([]byte{0x44}, 32),
			TreeSizeBytes:         512,
			EntryCount:            4,
		},
		Staging: &agentpb.BackupInstanceStagingAuthority{MaxTreeBytes: 512, MaxPlaintextBytes: 4096, MaxEntries: 4},
	}
}

func instanceRestoreTestStoredBytes(source uint64) uint64 {
	stored, err := backupformat.AgeStoredSize(source)
	if err != nil {
		panic(err)
	}
	return stored
}

func instanceRestoreReviewFixtureRef(character string) workexecution.Input {
	return workexecution.Input{
		ID:     ids.NewAt(ids.KindPlan, time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC), 11),
		SHA256: strings.Repeat(character, 64),
	}
}
