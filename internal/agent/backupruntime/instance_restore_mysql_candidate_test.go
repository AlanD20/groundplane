package backupruntime

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BAK-22, BAK-24: trust the sealed tool for this assigned Agent and platform.
func TestMySQLInstanceCandidateRejectsForeignToolPin(t *testing.T) {
	identity := workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost)}
	pin := mysql84protocol.RestoreToolPin{HostID: identity.HostID, Image: mysql84protocol.ReleaseImage{
		Architecture: "amd64", RepositoryDigest: "ghcr.io/test/mysql84-tools@sha256:" + strings.Repeat("a", 64),
		ConfigDigest: "sha256:" + strings.Repeat("b", 64),
	}, LocalImageID: "sha256:" + strings.Repeat("b", 64)}
	wire, err := executionplan.EncodeBackingInstanceMySQLTool(pin)
	if err != nil {
		t.Fatal(err)
	}
	candidate := &agentpb.BackingInstanceRuntime{MysqlRestoreTool: wire}
	selected, err := mySQLRestoreToolForAgent(candidate, identity, "linux", "amd64")
	if err != nil || selected != pin {
		t.Fatalf("assigned Agent did not recover its exact prepared tool: %+v %v", selected, err)
	}
	if _, err := mySQLRestoreToolForAgent(candidate, identity, "linux", "arm64"); err == nil {
		t.Fatal("Agent accepted a toolbox built for another architecture")
	}
	identity.HostID = ids.New(ids.KindHost)
	if _, err := mySQLRestoreToolForAgent(candidate, identity, "linux", "amd64"); err == nil {
		t.Fatal("Agent accepted a toolbox attested on another Host")
	}
	identity.HostID = pin.HostID
	wire.LocalImageIdSha256 = []byte(strings.Repeat("x", 32))
	if _, err := mySQLRestoreToolForAgent(candidate, identity, "linux", "amd64"); err == nil {
		t.Fatal("Agent accepted a different local toolbox identity")
	}
}

// BAK-22, BAK-24: substituted grants and lease expiry must never authorize
// the MySQL candidate or open its artifact/credential inputs.
func TestMySQLInstanceCandidateRequiresExactGrantedAttempt(t *testing.T) {
	fixture, now := postgresCandidateGrantFixture(t)
	if err := validateMySQLInstanceCandidateGrant(fixture.Plan, fixture.Attempt, fixture.Effect, fixture.GrantRevision, now); err != nil {
		t.Fatal(err)
	}
	substituted := fixture.Effect
	substituted.Target.VolumeID = ids.New(ids.KindVolume)
	reversed := fixture.Effect
	reversed.Step = backingchange.EnableCandidate
	if validateMySQLInstanceCandidateGrant(
		fixture.Plan,
		fixture.Attempt,
		substituted,
		fixture.GrantRevision,
		now,
	) == nil ||
		validateMySQLInstanceCandidateGrant(
			fixture.Plan,
			fixture.Attempt,
			reversed,
			fixture.GrantRevision,
			now,
		) == nil ||
		validateMySQLInstanceCandidateGrant(fixture.Plan, fixture.Attempt, fixture.Effect, 0, now) == nil ||
		validateMySQLInstanceCandidateGrant(
			fixture.Plan,
			fixture.Attempt,
			fixture.Effect,
			fixture.GrantRevision,
			fixture.Attempt.Deadline,
		) == nil {
		t.Fatal("an altered or expired MySQL candidate effect was accepted")
	}
}

// BAK-24: replay starts from the original scoped MySQL boot identity.
func TestMySQLInstanceCandidateRetainedIdentities(t *testing.T) {
	fixture, _ := postgresCandidateGrantFixture(t)
	request := mysqlrestorecandidate.Request{AttemptID: fixture.Attempt.ID}
	launch := mysqlrestorecandidate.Launch{ContainerID: strings.Repeat("a", 64),
		NetworkID: strings.Repeat("b", 64), RequestSHA256: strings.Repeat("c", 64),
		DataVolume: "gp-mysql-green-" + strings.ToLower(request.AttemptID) + "-data"}
	wire, err := encodeMySQLInstanceCandidateLaunch(launch)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := openMySQLInstanceCandidateLaunch(wire, request)
	if err != nil || replayed != launch {
		t.Fatalf("exact boot checkpoint was not replayed: %+v %v", replayed, err)
	}
	other := request
	other.AttemptID = ids.New(ids.KindAttempt)
	if _, err := openMySQLInstanceCandidateLaunch(wire, other); err == nil {
		t.Fatal("different attempt reused a private MySQL boot volume")
	}
	wire.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
	if _, err := openMySQLInstanceCandidateLaunch(wire, request); err == nil {
		t.Fatal("unexpected checkpoint fields were ignored")
	}
}

// BAK-24: the native checkpoint can rehydrate only the exact candidate boot
// and loader proposal for the original authenticated archive and stage.
func TestMySQLInstanceCandidateNativeLoaderRoundTrip(t *testing.T) {
	fixture, now := postgresCandidateGrantFixture(t)
	request := mysqlrestorecandidate.Request{TaskID: fixture.Attempt.TaskID, AttemptID: fixture.Attempt.ID,
		PointID: fixture.Plan.RecoveryPoint, ServiceID: fixture.Plan.Service, ImageID: "sha256:" + strings.Repeat("a", 64),
		ImageReference: "docker.io/library/mysql:8.4.13@sha256:" + strings.Repeat(
			"b",
			64,
		), ExpectedCatalogInventorySHA256: strings.Repeat("c", 64)}
	digest, err := request.Digest()
	if err != nil {
		t.Fatal(err)
	}
	launch := mysqlrestorecandidate.Launch{ContainerID: strings.Repeat("1", 64), NetworkID: strings.Repeat("2", 64),
		RequestSHA256: hex.EncodeToString(
			digest[:],
		), DataVolume: "gp-mysql-green-" + strings.ToLower(request.AttemptID) + "-data"}
	pin := mysql84protocol.RestoreToolPin{HostID: fixture.Attempt.Executor.HostID, Image: mysql84protocol.ReleaseImage{
		Architecture: "amd64", RepositoryDigest: "ghcr.io/test/mysql84-tools@sha256:" + strings.Repeat("d", 64),
		ConfigDigest: "sha256:" + strings.Repeat("e", 64),
	}, LocalImageID: "sha256:" + strings.Repeat("e", 64)}
	tool, err := executionplan.EncodeBackingInstanceMySQLTool(pin)
	if err != nil {
		t.Fatal(err)
	}
	info := &agentpb.BackupInstanceRestoreArtifact{BackingProjectId: fixture.Plan.BackingProject,
		EnvironmentId: fixture.Plan.Environment, BackingServiceId: request.ServiceID, PointId: request.PointID,
		Archive: &agentpb.BackupInstanceArchiveEvidence{
			Format:                 agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1,
			FullTreeSha256:         bytes.Repeat([]byte{0x55}, 32),
			CatalogInventorySha256: bytes.Repeat([]byte{0xcc}, 32),
		}}
	plan := mysqlCandidatePlan{request: request, tool: pin, started: fixture.Attempt,
		spec: instancestage.Spec{TaskID: request.TaskID, AttemptID: request.AttemptID, Engine: instancestage.MySQL},
		bound: executionplan.BoundBackingChange{Plan: fixture.Plan, Artifact: info,
			Runtime: &agentpb.BackingInstanceRuntime{ImageReference: request.ImageReference,
				LocalImageIdSha256: bytes.Repeat([]byte{0xaa}, 32), MysqlRestoreTool: tool}}}
	boot := mysqlrestorecandidate.BootEvidence{ServerVersion: "8.4.13", Runtime: mysqlinstancebackup.Runtime{
		ContainerID: launch.ContainerID, StartedAt: now.Add(-time.Millisecond), ServiceID: request.ServiceID, ImageID: request.ImageID,
		ServerUUID: "11111111-2222-3333-4444-555555555555", DataVolume: launch.DataVolume, IsolationNetwork: launch.NetworkID}}
	loaderRequest := mysqlinstancebackup.Request{Operation: mysqlinstancebackup.Restore,
		TaskID: request.TaskID, AttemptID: request.AttemptID, PointID: request.PointID,
		Runtime: boot.Runtime, ToolImageReference: tool.GetImageReference(), ToolImageID: pin.LocalImageID,
		StagingVolume: plan.spec.VolumeName(), ExpectedCatalogInventorySHA256: request.ExpectedCatalogInventorySHA256}
	loader, err := mysqlinstancebackup.RetainedRestoreLaunch(loaderRequest, strings.Repeat("3", 64))
	if err != nil {
		t.Fatal(err)
	}
	var observed executionplan.MySQLLoaderObservation
	recorder := mysqlCandidateLoaderRecorder{plan: plan, checkpoint: mysqlInstanceLoaderCheckpoint{
		Launch: launch, Boot: boot, StageDevice: 5, StageInode: 11,
	}, record: func(_ context.Context, value executionplan.MySQLLoaderObservation) error {
		observed = value
		return nil
	}}
	if err := recorder.RecordMySQLInstanceBackupLaunch(t.Context(), loader); err != nil {
		t.Fatal(err)
	}
	retained, err := plan.openLoaderCheckpoint(launch, observed)
	if err != nil || retained.Launch != launch || retained.Boot != boot || retained.StageDevice != 5 ||
		retained.StageInode != 11 ||
		retained.HelperID != loader.HelperID ||
		retained.HelperRequestSHA256 != loader.RequestSHA256 ||
		observed.ArtifactSHA256 != fixture.Plan.RestoreArtifact.SHA256 ||
		observed.ArchiveTreeSHA256 != strings.Repeat("5", 64) {
		t.Fatalf("native loader changed scoped boot or storage: %+v %v", retained, err)
	}
	changed := observed
	changed.HelperID = launch.ContainerID
	if _, err := plan.openLoaderCheckpoint(launch, changed); err == nil {
		t.Fatal("loader was allowed to reuse candidate container identity")
	}
	changed = observed
	changed.ArtifactSHA256 = strings.Repeat("4", 64)
	if _, err := plan.openLoaderCheckpoint(launch, changed); err == nil {
		t.Fatal("retained loader was accepted for an unrelated restore artifact")
	}
}

// BAK-24: credential delivery failure and repeat callbacks cannot turn a
// partial mutation into a verified candidate or invoke the engine twice.
func TestMySQLInstanceCandidateBootstrapCapabilityRunsOnce(t *testing.T) {
	ctx := t.Context()
	engineErr := errs.New(errs.KindStateConflict, "engine denied")
	calls := 0
	effect := func(value []byte) (MySQLInstanceCandidateResult, error) {
		if string(value) != "temporary" {
			t.Fatal("engine received a substituted credential")
		}
		calls++
		return MySQLInstanceCandidateResult{}, engineErr
	}
	deny := errors.New("credential denied")
	deps := MySQLInstanceCandidateDependencies{
		UseBootstrap: func(context.Context, func([]byte) error) error { return deny },
	}
	expired, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := withMySQLCandidateBootstrap(expired, deps, effect); !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatalf("expired grant tried to open a credential: %v", err)
	}
	if _, err := withMySQLCandidateBootstrap(ctx, deps, effect); !errors.Is(err, deny) || calls != 0 {
		t.Fatalf("unavailable credential touched the engine: %v", err)
	}
	deps.UseBootstrap = func(_ context.Context, use func([]byte) error) error {
		_ = use([]byte("temporary"))
		return nil
	}
	if _, err := withMySQLCandidateBootstrap(ctx, deps, effect); !errors.Is(err, engineErr) || calls != 1 {
		t.Fatalf("credential wrapper could incorrectly acknowledge a failed engine action: %v", err)
	}
	deps.UseBootstrap = func(_ context.Context, use func([]byte) error) error {
		_ = use([]byte("temporary"))
		_ = use([]byte("unrelated credential"))
		return nil
	}
	if _, err := withMySQLCandidateBootstrap(ctx, deps, effect); err == nil || calls != 2 {
		t.Fatalf("credential wrapper replay supplied a second engine action: %v", err)
	}
}
