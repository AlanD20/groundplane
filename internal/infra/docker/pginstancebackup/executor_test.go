package pginstancebackup

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BAK-22: reject an unsupported source before writing a stage and keep an
// invalid or interrupted capture from becoming publishable.
func TestCaptureAdmissionAndToolboxCleanup(t *testing.T) {
	cases := []struct {
		name           string
		preflight      string
		stageOwned     bool
		mutate         string
		wantCommands   string
		wantErr        bool
		wantPreflights int
		wantWriter     bool
	}{
		{
			name:           "verified capture",
			preflight:      "ready",
			stageOwned:     true,
			wantCommands:   "preflight catalog version capture verify receipt",
			wantPreflights: 1,
			wantWriter:     true,
		},
		{name: "foreign stage", preflight: "ready", wantErr: true},
		{
			name:       "ordinary volume is not a private stage",
			preflight:  "ready",
			stageOwned: true,
			mutate:     "plain-stage",
			wantErr:    true,
		},
		{name: "foreign source socket", preflight: "ready", stageOwned: true, mutate: "socket", wantErr: true},
		{
			name:           "custom tablespace",
			preflight:      "unsupported",
			stageOwned:     true,
			wantCommands:   "preflight",
			wantErr:        true,
			wantPreflights: 1,
		},
		{
			name:       "source changed since agent observation",
			preflight:  "ready",
			stageOwned: true,
			mutate:     "pre-observed-restart",
			wantErr:    true,
		},
		{
			name:           "source restarted before launch",
			preflight:      "ready",
			stageOwned:     true,
			mutate:         "restart",
			wantCommands:   "preflight catalog version",
			wantErr:        true,
			wantPreflights: 1,
		},
		{
			name:           "bad WAL",
			preflight:      "ready",
			stageOwned:     true,
			mutate:         "verify",
			wantCommands:   "preflight catalog version capture verify",
			wantErr:        true,
			wantPreflights: 1,
			wantWriter:     true,
		},
		{
			name:           "nonzero writer exit",
			preflight:      "ready",
			stageOwned:     true,
			mutate:         "exit",
			wantCommands:   "preflight catalog version capture",
			wantErr:        true,
			wantPreflights: 1,
			wantWriter:     true,
		},
		{
			name:           "cancelled capture",
			preflight:      "ready",
			stageOwned:     true,
			mutate:         "cancel",
			wantCommands:   "preflight catalog version capture",
			wantErr:        true,
			wantPreflights: 1,
			wantWriter:     true,
		},
		{
			name:           "launch record rejected",
			preflight:      "ready",
			stageOwned:     true,
			mutate:         "recorder",
			wantCommands:   "preflight catalog version",
			wantErr:        true,
			wantPreflights: 1,
			wantWriter:     true,
		},
		{
			name:           "writer stage mount differs before record",
			preflight:      "ready",
			stageOwned:     true,
			mutate:         "foreign-writer",
			wantCommands:   "preflight catalog version",
			wantErr:        true,
			wantPreflights: 1,
			wantWriter:     true,
		},
		{
			name:           "retained receipt does not match writer",
			preflight:      "ready",
			stageOwned:     true,
			mutate:         "changed-receipt",
			wantCommands:   "preflight catalog version capture verify receipt",
			wantErr:        true,
			wantPreflights: 1,
			wantWriter:     true,
		},
	}
	for _, candidate := range cases {
		t.Run(candidate.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			request := captureFixtureRequest()
			simulated := &toolboxFixture{t: t, request: request, cancel: cancel, stageOwned: candidate.stageOwned,
				preflight: candidate.preflight, mutate: candidate.mutate, containers: make(map[string]*testToolbox)}
			executor := simulated.executor(t)
			evidence, err := executor.Capture(ctx, request, simulated.record)
			if (err != nil) != candidate.wantErr || strings.Join(simulated.executed, " ") != candidate.wantCommands ||
				simulated.preflightCount != candidate.wantPreflights || (simulated.writerID != "") != candidate.wantWriter ||
				len(
					simulated.containers,
				) > 1 || candidate.wantWriter && simulated.containers[simulated.writerID] == nil {
				t.Fatalf(
					"err=%v, commands=%v, preflights=%d, retained containers=%d writer=%q",
					err,
					simulated.executed,
					simulated.preflightCount,
					len(simulated.containers),
					simulated.writerID,
				)
			}
			if candidate.mutate == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatalf("interrupted capture returned %v", err)
			}
			if candidate.mutate == "verify" && strings.Contains(err.Error(), "private") {
				t.Fatalf("tool diagnostics escaped into task error: %v", err)
			}
			if candidate.mutate == "foreign-writer" && simulated.recorded.ToolContainerID != "" {
				t.Fatal("foreign writer identity was recorded")
			}
			if (evidence != (CatalogEvidence{})) == candidate.wantErr {
				t.Fatalf("catalog evidence admitted or discarded incorrectly: %+v, %v", evidence, err)
			}
		})
	}
}

// BAK-24: after launch uncertainty, the exact recorded writer finishes at
// most once. A durable created-only checkpoint does not authorize relaunch.
func TestResumeRetainedWriterDoesNotRepeatCapture(t *testing.T) {
	for _, mutation := range []string{"cancel", "recorder"} {
		t.Run(mutation, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			request := captureFixtureRequest()
			fixture := &toolboxFixture{t: t, request: request, cancel: cancel, stageOwned: true,
				preflight: "ready", mutate: mutation, containers: make(map[string]*testToolbox)}
			executor := fixture.executor(t)
			if _, err := executor.Capture(ctx, request, fixture.record); err == nil {
				t.Fatal("uncertain launch was reported complete")
			}
			start := fixture.recorded
			fixture.mutate = "source-unavailable"
			evidence, resumed := executor.Resume(t.Context(), request, start)
			state, observed := executor.Observe(t.Context(), request, start)
			if mutation == "cancel" {
				if resumed != nil || observed != nil || state != CaptureSucceeded || fixture.writerStarts != 1 ||
					evidence.SourceServerVersion != "16.9" || evidence.BackupToolVersion != "16.11" {
					t.Fatalf(
						"writer did not resume exactly once: state=%d errors=%v,%v executions=%v",
						state,
						resumed,
						observed,
						fixture.executed,
					)
				}
			} else if resumed == nil || observed != nil || state != CaptureUnstarted || fixture.writerStarts != 0 {
				t.Fatalf("created writer incorrectly resumed: state=%d errors=%v,%v executions=%v", state, resumed, observed, fixture.executed)
			}
			if err := executor.Retire(t.Context(), request, start); err != nil || len(fixture.containers) != 0 {
				t.Fatalf("exact recorded writer did not retire: err=%v", err)
			}
			fixture.stageOwned = false
			if err := executor.Retire(t.Context(), request, start); err != nil {
				t.Fatalf("retirement did not reconcile an already absent writer: %v", err)
			}
		})
	}
}

// BAK-24: rollback of an unacknowledged create removes only an exact writer
// that never started. Ambiguous stage ownership and already-started writers
// remain for reconciliation.
func TestRetireUnacknowledgedRequiresExactCreatedWriter(t *testing.T) {
	for _, mutation := range []string{"unused", "started", "foreign-writer"} {
		t.Run(mutation, func(t *testing.T) {
			request := captureFixtureRequest()
			fixture := &toolboxFixture{t: t, request: request, stageOwned: true,
				preflight: "ready", mutate: "recorder", containers: make(map[string]*testToolbox)}
			executor := fixture.executor(t)
			if _, err := executor.Capture(t.Context(), request, fixture.record); err == nil {
				t.Fatal("lost launch acknowledgement was treated as durable")
			}
			fixture.mutate = mutation
			if mutation == "started" {
				fixture.containers[fixture.writerID].state = toolCompletion{
					Status:    "running",
					Running:   true,
					StartedAt: request.Source.StartedAt,
				}
			}
			err := executor.RetireUnacknowledged(t.Context(), request)
			retired := fixture.containers[fixture.writerID] == nil
			if (mutation == "unused") != retired || (err == nil) != retired {
				t.Fatalf("retired=%v err=%v", retired, err)
			}
			if retired {
				fixture.stageOwned = false
				if err := executor.RetireUnacknowledged(t.Context(), request); err != nil {
					t.Fatalf("retirement did not reconcile an already absent writer: %v", err)
				}
			}
		})
	}
}

// BAK-22: only sanitized cluster and packaged tool versions escape the read-
// only catalog probes. No writer is needed to emit that receipt.
func TestObserveVersionsReturnsCatalogDigestWithoutStartingWriter(t *testing.T) {
	request := captureFixtureRequest()
	fixture := &toolboxFixture{t: t, request: request, stageOwned: true, containers: make(map[string]*testToolbox)}
	executor := fixture.executor(t)
	observed, err := executor.ObserveVersions(t.Context(), request)
	wantDigest := strings.Repeat("d", 64)
	if err != nil || observed.Format != backupobject.SourceFormatPostgresInstance ||
		observed.SourceServerVersion != "16.9" ||
		observed.BackupToolVersion != "16.11" ||
		hex.EncodeToString(observed.CatalogInventorySHA256[:]) != wantDigest ||
		fixture.writerStarts != 0 ||
		len(fixture.containers) != 0 {
		t.Fatalf("evidence=%+v err=%v writerStarts=%d", observed, err, fixture.writerStarts)
	}

	for _, candidate := range []struct{ source, tool string }{
		{catalogFixtureLine() + "\n" + catalogFixtureLine(), "16.11"},
		{"16.9\tcustomer-catalog\t1796515200.000000", "16.11"},
		{"16.9\t" + wantDigest, "16.11"},
		{catalogFixtureLine(), "17.11"},
	} {
		if invalid, err := parseCaptureCatalog(candidate.source, candidate.tool); err == nil ||
			invalid != (captureCatalog{}) {
			t.Fatalf("invalid receipt was admitted: %+v, %v", invalid, err)
		}
	}
}

func catalogFixtureLine() string {
	return "16.9\t" + strings.Repeat("d", 64) + "\t1796515200.000000"
}

func captureFixtureRequest() CaptureRequest {
	return CaptureRequest{PointID: ids.New(ids.KindRecoveryPoint),
		Stage: Stage{
			TaskID:    ids.New(ids.KindTask),
			AttemptID: ids.New(ids.KindAttempt),
			Engine:    instancestage.Postgres,
		}, Timeout: time.Minute, Source: Source{
			ContainerID: strings.Repeat("1", 64), ImageID: "sha256:" + strings.Repeat("2", 64),
			StartedAt: time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC),
			Socket: postgres16protocol.SocketVolume{
				EnvironmentID: ids.New(ids.KindEnvironment),
				ServiceID:     ids.New(ids.KindService),
			},
		}}
}

type toolboxFixture struct {
	t              *testing.T
	request        CaptureRequest
	cancel         context.CancelFunc
	stageOwned     bool
	preflight      string
	mutate         string
	containers     map[string]*testToolbox
	created        int
	writerID       string
	writerStarts   int
	recorded       CaptureStart
	preflightCount int
	executed       []string
}

type testToolbox struct {
	tool  string
	phase string
	state toolCompletion
}

func (fixture *toolboxFixture) executor(t *testing.T) *Executor {
	t.Helper()
	commands := runner.NewFake()
	commands.RunFunc = fixture.run
	executor, err := New(commands, testRelease())
	if err != nil {
		t.Fatal(err)
	}
	// The shared instancestage tests cover real descriptor ownership. This
	// adapter fixture models the acknowledged receipt without touching host state.
	executor.validateStageVolume = func(ctx context.Context, stage Stage, observed instancestage.Volume) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if stage != fixture.request.Stage || observed.Labels[AttemptLabel] != stage.AttemptID ||
			observed.Labels[captureTaskLabel] != stage.TaskID || observed.Options["type"] != "none" || observed.Options["o"] != "bind" {
			return errs.New(errs.KindStateConflict, "observed managed stage differs from fixture authority")
		}
		return nil
	}
	return executor
}

func (fixture *toolboxFixture) record(_ context.Context, start CaptureStart) error {
	writer := fixture.containers[start.ToolContainerID]
	if writer == nil || writer.phase != "capture" || writer.state.Status != "created" ||
		start.PointID != fixture.request.PointID || start.DockerStagingVolumeName != fixture.request.Stage.VolumeName() {
		fixture.t.Fatalf("unexpected durable launch: %+v", start)
	}
	fixture.recorded = start
	if fixture.mutate == "recorder" {
		return errs.New(errs.KindRequestFailed, "checkpoint receipt was lost")
	}
	return nil
}

func (fixture *toolboxFixture) run(ctx context.Context, options runner.RunCmdOpts) (runner.Result, error) {
	fixture.t.Helper()
	arguments := options.Args[1:]
	switch strings.Join(arguments[:2], " ") {
	case "container inspect":
		started := fixture.request.Source.StartedAt
		id := arguments[len(arguments)-1]
		if tool := fixture.containers[id]; tool != nil {
			if tool.phase == "capture" {
				return fixture.writerInspection(id, tool), nil
			}
			encoded, err := json.Marshal(tool.state)
			if err != nil {
				fixture.t.Fatal(err)
			}
			return runner.Result{Stdout: encoded}, nil
		}
		if fixture.mutate == "source-unavailable" && id == fixture.request.Source.ContainerID {
			fixture.t.Fatal("resume attempted to inspect the live database after retaining the exact writer")
		}
		if fixture.mutate == "pre-observed-restart" || fixture.mutate == "restart" && len(fixture.executed) >= 2 {
			started = started.Add(time.Second)
		}
		socket := fixture.request.Source.Socket
		report := fmt.Sprintf(`{"Id":%q,"Image":%q,"State":{"Running":true,"StartedAt":%q},
			"Labels":{"com.groundplane.environment-id":%q,"com.groundplane.service-id":%q,"com.docker.compose.project":%q},"Mounts":[
			{"Type":"volume","Name":%q,"Destination":"/var/run/postgresql","RW":true},
			{"Type":"bind","Destination":"/opt/groundplane/postgres16","RW":false}
		]}`, fixture.request.Source.ContainerID, fixture.request.Source.ImageID, started.Format(time.RFC3339),
			socket.EnvironmentID, socket.ServiceID, socket.ProjectName(), socket.DockerName())
		return runner.Result{Stdout: []byte(report)}, nil
	case "volume inspect":
		name := arguments[2]
		owner := "foreign"
		if fixture.stageOwned {
			owner = fixture.request.Stage.AttemptID
		}
		labels := map[string]string{AttemptLabel: owner, captureTaskLabel: fixture.request.Stage.TaskID}
		options := map[string]string{"type": "none", "o": "bind", "device": "/fixture/private-owned-stage"}
		if fixture.mutate == "plain-stage" {
			options = nil
		}
		if socket := fixture.request.Source.Socket; name == socket.DockerName() {
			options = nil
			labels = socket.Labels()
			labels["com.docker.compose.project"] = socket.ProjectName()
			labels["com.docker.compose.volume"] = postgres16protocol.SocketVolumeComposeName
			if fixture.mutate == "socket" {
				labels["com.groundplane.service-id"] = "foreign"
			}
		}
		encoded, err := json.Marshal(
			[]instancestage.Volume{{Name: name, Driver: "local", Scope: "local", Labels: labels, Options: options}},
		)
		if err != nil {
			fixture.t.Fatal(err)
		}
		return runner.Result{Stdout: encoded}, nil
	case "container create":
		var tool, phase string
		for _, argument := range arguments {
			if executable, found := strings.CutPrefix(argument, "--entrypoint="); found {
				tool = path.Base(executable)
			}
			if name, found := strings.CutPrefix(argument, "--name="+fixture.request.Stage.VolumeName()+"-"); found {
				phase = name
			}
		}
		if tool == "" || phase == "" {
			fixture.t.Fatal("toolbox has no executable")
		}
		fixture.created++
		id := fmt.Sprintf("%064x", 100+fixture.created)
		fixture.containers[id] = &testToolbox{tool: tool, phase: phase, state: toolCompletion{Status: "created"}}
		if phase == "capture" {
			if fixture.writerID != "" {
				fixture.t.Fatal("new writer created while the recorded writer exists")
			}
			fixture.writerID = id
		}
		return runner.Result{Stdout: []byte(id + "\n")}, nil
	case "container start":
		id := arguments[len(arguments)-1]
		tool := fixture.containers[id]
		if tool == nil || tool.state.Status != "created" {
			fixture.t.Fatal("unexpected toolbox started")
		}
		fixture.executed = append(fixture.executed, tool.phase)
		tool.state = toolCompletion{Status: "exited", StartedAt: fixture.request.Source.StartedAt,
			FinishedAt: fixture.request.Source.StartedAt.Add(time.Second)}
		switch tool.tool {
		case "psql":
			if tool.phase == "catalog" {
				return runner.Result{Stdout: []byte(catalogFixtureLine() + "\n")}, nil
			}
			fixture.preflightCount++
			return runner.Result{Stdout: []byte(fixture.preflight + "\n")}, nil
		case "pg_basebackup":
			return runner.Result{Stdout: []byte("pg_basebackup (PostgreSQL) 16.11\n")}, nil
		case "sh":
			if tool.phase == "receipt" {
				digest := strings.Repeat("d", 64)
				if fixture.mutate == "changed-receipt" {
					digest = strings.Repeat("e", 64)
				}
				encoded, err := json.Marshal(
					catalogReceipt{SourceVersion: "16.9", ToolVersion: "16.11", Digest: digest},
				)
				if err != nil {
					fixture.t.Fatal(err)
				}
				return runner.Result{Stdout: append(encoded, '\n')}, nil
			}
			if tool.phase != "capture" {
				fixture.t.Fatal("unexpected shell appliance")
			}
			if fixture.recorded.ToolContainerID != id || fixture.mutate == "recorder" {
				fixture.t.Fatal("writer started without a durable checkpoint")
			}
			fixture.writerStarts++
			if fixture.mutate == "exit" {
				tool.state.ExitCode = 1
			}
			if fixture.mutate == "cancel" {
				tool.state = toolCompletion{
					Status:    "running",
					Running:   true,
					StartedAt: fixture.request.Source.StartedAt,
				}
				fixture.cancel()
				return runner.Result{}, ctx.Err()
			}
		case "pg_verifybackup":
			if fixture.mutate == "verify" {
				return runner.Result{
						Stderr:   []byte("private WAL diagnostic"),
						ExitCode: 1,
					}, errs.New(
						errs.KindInternal,
						"private WAL diagnostic",
					)
			}
		default:
			fixture.t.Fatal("unrecognized executable")
		}
	case "container wait":
		id := arguments[len(arguments)-1]
		if fixture.recorded.ToolContainerID != id || fixture.containers[id].state.Status != "running" {
			fixture.t.Fatal("unexpected writer wait")
		}
		fixture.containers[id].state = toolCompletion{Status: "exited", StartedAt: fixture.request.Source.StartedAt,
			FinishedAt: fixture.request.Source.StartedAt.Add(time.Second)}
	case "container rm":
		id := arguments[len(arguments)-1]
		if fixture.containers[id] == nil || ctx.Err() != nil {
			fixture.t.Fatal("owned toolbox did not receive bounded cleanup")
		}
		if fixture.containers[id].phase == "capture" &&
			(len(arguments) != 3 || id != fixture.recorded.ToolContainerID) {
			fixture.t.Fatal("writer removal was not an explicit non-force retirement")
		}
		delete(fixture.containers, id)
	case "container ls":
		for _, argument := range arguments {
			if name, found := strings.CutPrefix(argument, "--filter=name="); found {
				if name != fixture.request.Stage.VolumeName()+"-capture" {
					fixture.t.Fatal("retirement looked up a different writer name")
				}
				if fixture.containers[fixture.writerID] != nil {
					return runner.Result{Stdout: []byte(fixture.writerID + "\n")}, nil
				}
				break
			}
			if id, found := strings.CutPrefix(argument, "--filter=id="); found {
				if id != fixture.recorded.ToolContainerID {
					fixture.t.Fatal("retirement looked up a different writer")
				}
				if fixture.containers[id] != nil {
					return runner.Result{Stdout: []byte(id + "\n")}, nil
				}
				break
			}
		}
	default:
		fixture.t.Fatalf("unexpected Docker command %v", arguments)
	}
	return runner.Result{}, nil
}

func (fixture *toolboxFixture) writerInspection(id string, tool *testToolbox) runner.Result {
	request := fixture.request
	release := testRelease()
	var observed captureWriterInspection
	baseline, err := parseCaptureCatalog(catalogFixtureLine(), "16.11")
	if err != nil {
		fixture.t.Fatal(err)
	}
	expected := captureTool(request, baseline)
	observed.ID, observed.Name, observed.Image = id, "/"+expected.name(), release.ImageID
	observed.Config.Image, observed.Config.User = release.RepositoryDigest, "70:70"
	observed.Config.Entrypoint, observed.Config.Command = []string{expected.entrypoint()}, expected.arguments
	observed.Config.Labels = map[string]string{
		AttemptLabel:            request.Stage.AttemptID,
		captureTaskLabel:        request.Stage.TaskID,
		capturePointLabel:       request.PointID,
		captureSourceLabel:      request.Source.ContainerID,
		captureSourceStartLabel: request.Source.StartedAt.Format(time.RFC3339Nano),
	}
	observed.HostConfig.NetworkMode, observed.HostConfig.ReadonlyRootfs = "none", true
	observed.HostConfig.CapDrop, observed.HostConfig.SecurityOpt = []string{"ALL"}, []string{"no-new-privileges"}
	observed.HostConfig.RestartPolicy.Name = "no"
	mountName := request.Stage.VolumeName()
	if fixture.mutate == "foreign-writer" {
		mountName = "wrong-stage"
	}
	v := fmt.Sprintf(`[{"Type":"volume","Name":%q,"Destination":%q,"RW":false},
		{"Type":"volume","Name":%q,"Destination":%q,"RW":true}]`, request.Source.Socket.DockerName(), socketDirectory,
		mountName, stageDirectory)
	if err := json.Unmarshal([]byte(v), &observed.Mounts); err != nil {
		fixture.t.Fatal(err)
	}
	observed.State = tool.state
	encoded, err := json.Marshal(observed)
	if err != nil {
		fixture.t.Fatal(err)
	}
	return runner.Result{Stdout: encoded}
}

func testRelease() postgres16protocol.ManagedReleaseImage {
	fileDigest := strings.Repeat("a", 64)
	launch := postgres16protocol.ManagedLaunchProfileSHA256()
	return postgres16protocol.ManagedReleaseImage{
		RepositoryDigest: "ghcr.io/fixture/postgres16-tools@sha256:" + strings.Repeat("b", 64),
		ImageID:          "sha256:" + strings.Repeat("c", 64),
		Manifest: postgres16protocol.ManagedReleaseManifest{
			Schema: 1, OS: "linux", Architecture: "amd64", PostgreSQLMajor: 16,
			HelperSHA256: fileDigest, GateSHA256: fileDigest, PGDumpSHA256: fileDigest,
			PGRestoreSHA256: fileDigest, PSQLSHA256: fileDigest, LaunchProfileSHA256: hex.EncodeToString(launch[:]),
			GateSeccompSHA256: fileDigest,
		},
	}
}
