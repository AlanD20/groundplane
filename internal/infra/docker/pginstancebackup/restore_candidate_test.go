package pginstancebackup

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BAK-22 / BAK-24: the archive is checked before any candidate starts, and
// proof binds the only isolated candidate with its original staged inode.
func TestRestoreCandidateRequireKnownArchiveAndIsolatedRuntime(t *testing.T) {
	for _, variant := range []struct {
		name         string
		fault        string
		wantCreates  int
		wantStarts   int
		wantVerified bool
	}{
		{name: "verified candidate", wantCreates: 1, wantStarts: 1, wantVerified: true},
		{name: "corrupt staged archive", fault: "archive"},
		{name: "extra writable mount", fault: "mount", wantCreates: 1},
		{name: "foreign network", fault: "network", wantCreates: 1},
		{name: "launch checkpoint lost", fault: "checkpoint", wantCreates: 1},
		{name: "different recovered catalog", fault: "catalog", wantCreates: 1, wantStarts: 1},
		{name: "different candidate data device", fault: "device", wantCreates: 1, wantStarts: 1},
	} {
		t.Run(variant.name, func(t *testing.T) {
			fixture := newRestoreFixture(t, variant.fault)
			evidence, err := fixture.executor.PrepareRestoreCandidate(t.Context(), fixture.request, fixture.record)
			if fixture.candidateCreates != variant.wantCreates || fixture.candidateStarts != variant.wantStarts ||
				(err == nil) != variant.wantVerified || fixture.verifyRuns != 1 {
				t.Fatalf("creates=%d starts=%d checks=%d evidence=%+v err=%v", fixture.candidateCreates,
					fixture.candidateStarts, fixture.verifyRuns, evidence, err)
			}
			if !variant.wantVerified {
				if fixture.candidateRetired {
					t.Fatal("an uncertain candidate was silently discarded")
				}
				return
			}
			if evidence.Storage.DataDevice != 17 || evidence.Storage.DataInode != 19 ||
				evidence.Storage.PayloadInode != 18 ||
				evidence.Storage.DataDirectory != "data" ||
				evidence.Storage.DockerVolume != fixture.request.Stage.VolumeName() ||
				evidence.CatalogSHA256 != fixture.request.ExpectedCatalogSHA256 ||
				evidence.ContainerID != candidateTestID() {
				t.Fatalf("unexpected isolated candidate evidence: %+v", evidence)
			}
			resumed, err := fixture.executor.ResumeRestoreCandidate(t.Context(), fixture.request, fixture.recorded)
			if err != nil || resumed != evidence || fixture.verifyRuns != 1 || fixture.candidateStarts != 1 {
				t.Fatalf("resume changed the actual candidate, evidence=%+v err=%v", resumed, err)
			}
			if err := fixture.executor.RetireRestoreCandidate(t.Context(), fixture.request, fixture.recorded); err != nil ||
				!fixture.candidateRetired {
				t.Fatalf("verified candidate container did not retire: %v", err)
			}
		})
	}
}

func TestRetireUnacknowledgedRestoreCandidateOnlyRemovesUnstartedRuntime(t *testing.T) {
	for _, variant := range []string{"unused", "running", "wrong-network"} {
		t.Run(variant, func(t *testing.T) {
			fixture := newRestoreFixture(t, "checkpoint")
			if _, err := fixture.executor.PrepareRestoreCandidate(t.Context(), fixture.request, fixture.record); err == nil {
				t.Fatal("an unacknowledged candidate was accepted")
			}
			fixture.fault = ""
			switch variant {
			case "running":
				fixture.state = toolCompletion{
					Status:    "running",
					Running:   true,
					StartedAt: time.Unix(1796515200, 0).UTC(),
				}
			case "wrong-network":
				fixture.fault = "network"
			}
			err := fixture.executor.RetireUnacknowledgedRestoreCandidate(t.Context(), fixture.request)
			if (err == nil) != (variant == "unused") || fixture.candidateRetired != (variant == "unused") {
				t.Fatalf("candidate retired=%v err=%v", fixture.candidateRetired, err)
			}
		})
	}
}

type restoreFixture struct {
	t                *testing.T
	request          RestoreCandidateRequest
	executor         *Executor
	fault            string
	recorded         RestoreCandidateLaunch
	verifyRuns       int
	candidateCreates int
	candidateStarts  int
	candidateRetired bool
	state            toolCompletion
}

func newRestoreFixture(t *testing.T, fault string) *restoreFixture {
	t.Helper()
	request := captureFixtureRequest()
	fixture := &restoreFixture{t: t, fault: fault, request: RestoreCandidateRequest{
		Stage: request.Stage, PointID: request.PointID, Timeout: time.Minute,
		ImageReference: "postgres:16.11-alpine@sha256:" + strings.Repeat(
			"e",
			64,
		), ImageID: "sha256:" + strings.Repeat("f", 64),
	}}
	if _, err := hex.Decode(fixture.request.ExpectedCatalogSHA256[:], []byte(strings.Repeat("d", 64))); err != nil {
		t.Fatal(err)
	}
	commands := runner.NewFake()
	commands.RunFunc = fixture.run
	restore, err := NewRestoreExecutor(commands, testRelease().RepositoryDigest)
	if err != nil {
		t.Fatal(err)
	}
	executor := &restore.runtime
	executor.validateStageVolume = func(_ context.Context, stage Stage, volume instancestage.Volume) error {
		if stage != fixture.request.Stage || volume.Name != stage.VolumeName() ||
			volume.Labels[captureTaskLabel] != stage.TaskID {
			return errs.New(errs.KindStateConflict, "fixture stage ownership differs")
		}
		return nil
	}
	fixture.executor = executor
	return fixture
}

func (fixture *restoreFixture) record(_ context.Context, launch RestoreCandidateLaunch) error {
	fixture.t.Helper()
	if fixture.state.Status != "created" || launch.PointID != fixture.request.PointID ||
		launch.ContainerID != candidateTestID() {
		fixture.t.Fatalf("unexpected candidate launch record: %+v", launch)
	}
	fixture.recorded = launch
	if fixture.fault == "checkpoint" {
		return errs.New(errs.KindRequestFailed, "fixture lost checkpoint reply")
	}
	return nil
}

func (fixture *restoreFixture) run(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
	fixture.t.Helper()
	args := options.Args[1:]
	last := args[len(args)-1]
	switch strings.Join(args[:2], " ") {
	case "volume inspect":
		return fixture.encodeVolume(), nil
	case "container create":
		if slices.Contains(args, "--entrypoint="+toolDirectory+"/pg_verifybackup") {
			if !slices.Contains(args, testRelease().RepositoryDigest) || !slices.Contains(args, "--pull=never") {
				fixture.t.Fatal("archive verifier did not use the pinned local tools image")
			}
			return runner.Result{Stdout: []byte(strings.Repeat("3", 64) + "\n")}, nil
		}
		if fixture.verifyRuns != 1 || !slices.Contains(args, "--entrypoint=/bin/sh") ||
			!slices.Contains(
				args,
				"--network=none",
			) || !slices.Contains(args, "--mount="+volumeMount(fixture.request.Stage.VolumeName(), restoreMountDirectory, false)) {
			fixture.t.Fatal("candidate created outside isolated and verified stage")
		}
		fixture.candidateCreates++
		fixture.state = toolCompletion{Status: "created"}
		return runner.Result{Stdout: []byte(candidateTestID() + "\n")}, nil
	case "container start":
		if last == strings.Repeat("3", 64) {
			fixture.verifyRuns++
			if fixture.fault == "archive" {
				return runner.Result{ExitCode: 1}, errs.New(errs.KindRequestFailed, "fixture corrupt archive")
			}
			return runner.Result{}, nil
		}
		if last != candidateTestID() || fixture.recorded.ContainerID != last || fixture.state.Status != "created" {
			fixture.t.Fatal("candidate started without its original recorded launch")
		}
		fixture.candidateStarts++
		fixture.state = toolCompletion{Status: "running", Running: true, StartedAt: time.Unix(1796515200, 0).UTC()}
	case "container inspect":
		if last == strings.Repeat("3", 64) {
			started := time.Unix(1796515200, 0).UTC()
			state := toolCompletion{Status: "exited", StartedAt: started, FinishedAt: started.Add(time.Second)}
			encoded, err := json.Marshal(state)
			if err != nil {
				fixture.t.Fatal(err)
			}
			return runner.Result{Stdout: encoded}, nil
		}
		if last != candidateTestID() {
			fixture.t.Fatalf("inspected unrelated container %s", last)
		}
		return fixture.encodeCandidate(), nil
	case "container exec":
		if !slices.Contains(args, candidateTestID()) || fixture.state.Status != "running" {
			fixture.t.Fatal("probed a different or stopped database")
		}
		if slices.Contains(args, "/usr/local/bin/psql") {
			observed := catalogFixtureLine()
			if fixture.fault == "catalog" {
				observed = strings.Replace(observed, strings.Repeat("d", 64), strings.Repeat("b", 64), 1)
			}
			return runner.Result{Stdout: []byte(observed + "\n")}, nil
		}
		if last != restoreClusterPath {
			fixture.t.Fatalf("inspected unexpected data directory %s", last)
		}
		if fixture.fault == "device" {
			return runner.Result{Stdout: []byte("22 19 70 70 41c0\n")}, nil
		}
		return runner.Result{Stdout: []byte("17 19 70 70 41c0\n")}, nil
	case "container stop":
		if last != candidateTestID() || !fixture.state.Running {
			fixture.t.Fatal("tried to stop a different container")
		}
		fixture.state.Running = false
		fixture.state.Status = "exited"
		fixture.state.FinishedAt = fixture.state.StartedAt.Add(time.Second)
	case "container ls":
		if !slices.Contains(args, "--filter=id="+candidateTestID()) &&
			!slices.Contains(args, "--filter=name="+restoreCandidateName(fixture.request)) {
			fixture.t.Fatal("looked up a different candidate")
		}
		if !fixture.candidateRetired {
			return runner.Result{Stdout: []byte(candidateTestID() + "\n")}, nil
		}
	case "container rm":
		if last != strings.Repeat("3", 64) {
			if last != candidateTestID() || fixture.state.Running || slices.Contains(args, "--force") {
				fixture.t.Fatal("tried to remove a different or running container")
			}
			fixture.candidateRetired = true
		}
	default:
		fixture.t.Fatalf("unexpected Docker command %v", args)
	}
	return runner.Result{}, nil
}

func (fixture *restoreFixture) encodeVolume() runner.Result {
	fixture.t.Helper()
	stage := fixture.request.Stage
	actual := instancestage.Volume{Name: stage.VolumeName(), Driver: "local", Scope: "local", Labels: map[string]string{
		captureTaskLabel: stage.TaskID, "com.groundplane.backup-instance.device": "17", "com.groundplane.backup-instance.inode": "18",
	}}
	encoded, err := json.Marshal([]instancestage.Volume{actual})
	if err != nil {
		fixture.t.Fatal(err)
	}
	return runner.Result{Stdout: encoded}
}

func (fixture *restoreFixture) encodeCandidate() runner.Result {
	fixture.t.Helper()
	var observed restoreCandidateInspection
	observed.ID, observed.Name, observed.Image = candidateTestID(), "/"+restoreCandidateName(
		fixture.request,
	), fixture.request.ImageID
	observed.Config.Image, observed.Config.User = fixture.request.ImageReference, "70:70"
	observed.Config.Entrypoint, observed.Config.Command = []string{
		"/bin/sh",
	}, []string{
		"-ec",
		restoreCandidateScript,
		restoreProgram,
	}
	observed.Config.Labels = map[string]string{
		AttemptLabel:        fixture.request.Stage.AttemptID,
		captureTaskLabel:    fixture.request.Stage.TaskID,
		restorePointLabel:   fixture.request.PointID,
		restoreCatalogLabel: hex.EncodeToString(fixture.request.ExpectedCatalogSHA256[:]),
	}
	observed.HostConfig.NetworkMode, observed.HostConfig.ReadonlyRootfs = "none", true
	observed.HostConfig.CapDrop, observed.HostConfig.SecurityOpt = []string{"ALL"}, []string{"no-new-privileges"}
	observed.HostConfig.Tmpfs = map[string]string{restoreSocketDirectory: restoreSocketOptions}
	mounts := `[{"Type":"volume","Name":"` + fixture.request.Stage.VolumeName() + `","Destination":"` + restoreMountDirectory + `","RW":true}]`
	if fixture.fault == "mount" {
		mounts = strings.TrimSuffix(
			mounts,
			"]",
		) + `,{"Type":"volume","Name":"live-source-volume","Destination":"/original","RW":true}]`
	}
	if fixture.fault == "network" {
		observed.HostConfig.NetworkMode = "consumer"
	}
	if err := json.Unmarshal([]byte(mounts), &observed.Mounts); err != nil {
		fixture.t.Fatal(err)
	}
	observed.State = fixture.state
	encoded, err := json.Marshal(observed)
	if err != nil {
		fixture.t.Fatal(err)
	}
	return runner.Result{Stdout: encoded}
}

func candidateTestID() string { return strings.Repeat("4", 64) }
