package mysqlinstancebackup

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/api/types/volume"
	"github.com/moby/moby/client"
)

// BAK-22, BAK-23: a serving runtime or staging volume substituted during
// candidate election must fail before any helper can apply the full archive.
func TestRestoreRejectsChangedOwnershipBeforeStart(t *testing.T) {
	cases := []struct {
		name   string
		change func(*fakeEngine)
	}{
		{"serving runtime", func(engine *fakeEngine) { delete(engine.runtime.Config.Labels, RestoreCandidateLabel) }},
		{"published candidate port", func(engine *fakeEngine) { engine.runtime.HostConfig.PublishAllPorts = true }},
		{"foreign candidate network", func(engine *fakeEngine) {
			engine.runtime.NetworkSettings.Networks["isolated"].NetworkID = strings.Repeat("d", 64)
		}},
		{"additional candidate network member", func(engine *fakeEngine) {
			engine.isolation.Containers["unexpected-member"] = network.EndpointResource{}
		}},
		{"staging volume replaced during create", func(engine *fakeEngine) { engine.replaceVolume = true }},
	}
	for _, candidate := range cases {
		t.Run(candidate.name, func(t *testing.T) {
			executor, docker, request := newFixture()
			candidate.change(docker)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := executor.Run(ctx, request, testCredential(), docker)
			if err == nil || docker.started || docker.recorded || docker.wire.input != nil {
				t.Fatalf(
					"changed ownership allowed helper effects: err=%v started=%v recorded=%v",
					err,
					docker.started,
					docker.recorded,
				)
			}
		})
	}
}

// BAK-22: loss of the durable launch write must leave the helper unstarted.
// A successful launch must send the secret through stdin and the archive
// must remain mounted read-only while loading.
func TestRestoreRecordsLaunchBeforeDeliveringPrivateInput(t *testing.T) {
	executor, docker, request := newFixture()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	docker.recordErr = errs.New(errs.KindStateConflict, "durable launch failed")
	launch, err := executor.Run(ctx, request, testCredential(), docker)
	if err != docker.recordErr || launch.HelperID != docker.helperID || docker.started || docker.wire.input != nil {
		t.Fatalf("missing durable launch allowed helper effects: launch=%v err=%v", launch.HelperID, err)
	}

	executor, docker, request = newFixture()
	credential := testCredential()
	launch, err = executor.Run(ctx, request, credential, docker)
	if err != nil || launch.HelperID != docker.helperID || !docker.recorded || !docker.started ||
		!docker.wire.stdinClosed {
		t.Fatalf(
			"launch did not complete: id=%v err=%v recorded=%v started=%v",
			launch.HelperID,
			err,
			docker.recorded,
			docker.started,
		)
	}
	var delivered toolInput
	if err := json.Unmarshal(docker.wire.input, &delivered); err != nil ||
		delivered.Password != string(credential.Password) ||
		delivered.UUID != request.Runtime.ServerUUID ||
		delivered.User != credential.User {
		t.Fatal("private stdin did not preserve the captured identity and credential")
	}
	config, err := json.Marshal(docker.created)
	if err != nil || strings.Contains(string(config), string(credential.Password)) ||
		docker.created.HostConfig.LogConfig.Type != "none" ||
		!docker.created.HostConfig.ReadonlyRootfs ||
		!docker.created.HostConfig.Mounts[0].ReadOnly {
		t.Fatal("helper creation exposed private input or did not protect its archive")
	}
}

// BAK-22, BAK-24: recovery can read an authenticated result after losing an
// acknowledgement. It cannot latch onto a fresh request, rerun a writer, or
// retire it with force or by a reusable name.
func TestRetainedCaptureReconcilesExactWriterWithoutRelaunch(t *testing.T) {
	executor, docker, request := newFixture()
	request.Operation = Capture
	request.ExpectedCatalogInventorySHA256 = ""
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	launch, err := executor.Run(ctx, request, testCredential(), docker)
	if err != nil {
		t.Fatal(err)
	}
	state, err := executor.Observe(ctx, request, launch)
	if err != nil || state != CaptureSucceeded {
		t.Fatalf("expected successful stopped writer, state=%v err=%v", state, err)
	}
	evidence, err := executor.Resume(ctx, request, launch)
	if err != nil || evidence.ServerUUID != request.Runtime.ServerUUID || evidence.SourceServerVersion != "8.4.11" ||
		evidence.BackupToolVersion != "8.4.10" || evidence.CatalogInventorySHA256 != strings.Repeat("d", 64) ||
		docker.waits != 1 || docker.copies != 2 {
		t.Fatalf(
			"recovery altered writer or lost its observed identity: evidence=%+v err=%v waits=%d reads=%d",
			evidence,
			err,
			docker.waits,
			docker.copies,
		)
	}
	if _, err := executor.Run(ctx, request, testCredential(), docker); err == nil || docker.conflictCount != 1 {
		t.Fatal("existing writer name permitted another launch")
	}
	changed := request
	changed.PointID = "rp_01M8YJHX106BS6CKZVXYQM9FJ1"
	if _, err := executor.Resume(ctx, changed, launch); err == nil || docker.copies != 2 {
		t.Fatal("a different recovery point reused the captured receipt")
	}
	docker.extraMember = true
	if _, err := executor.Resume(ctx, request, launch); err == nil || docker.copies != 3 {
		t.Fatal("a receipt with additional archive members was accepted")
	}
	docker.removeErr = errs.New(errs.KindStateConflict, "remove reply was lost")
	if err := executor.Retire(ctx, request, launch); err != nil || docker.removeID != launch.HelperID ||
		docker.removeOptions.Force || docker.removeOptions.RemoveVolumes {
		t.Fatalf(
			"retirement did not reconcile exact helper absence with a safe remove: id=%s options=%+v err=%v",
			docker.removeID,
			docker.removeOptions,
			err,
		)
	}
	docker.stageMissing = true
	stageInspections := docker.stageInspections
	if err := executor.Retire(ctx, request, launch); err != nil {
		t.Fatalf("verified helper absence was not idempotent: %v", err)
	}
	if docker.stageInspections != stageInspections {
		t.Fatal("an absent helper still depended on its retired stage")
	}
}

// BAK-24: a created writer is not evidence that replay may start it. A helper
// which actually entered running may be observed and settled, never killed by
// retirement just because the original operator lost the response.
func TestCaptureRecoveryDoesNotStartUnstartedOrRetireRunningWriter(t *testing.T) {
	executor, docker, request := newFixture()
	request.Operation = Capture
	request.ExpectedCatalogInventorySHA256 = ""
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	docker.recordErr = errs.New(errs.KindStateConflict, "launch acknowledgement unavailable")
	launch, err := executor.Run(ctx, request, testCredential(), docker)
	if err == nil {
		t.Fatal("expected to lose writer acknowledgement")
	}
	if _, err := executor.Resume(ctx, request, launch); err == nil || docker.started || docker.waits != 0 ||
		docker.copies != 0 {
		t.Fatal("replay started or read an unstarted writer")
	}
	docker.helperState.Status = "running"
	docker.helperState.Running = true
	docker.helperState.StartedAt = time.Unix(600, 0).UTC().Format(time.RFC3339Nano)
	if err := executor.Retire(ctx, request, launch); err == nil || docker.removeID != "" {
		t.Fatal("retirement removed a running writer")
	}
	if _, err := executor.Resume(ctx, request, launch); err != nil || docker.started || docker.waits != 1 ||
		docker.copies != 1 {
		t.Fatalf("a running writer was not recovered only by waiting: %v", err)
	}
}

// BAK-24: restart recovery can reclaim a helper whose creation reached Docker
// before the launch checkpoint, after proving it never started.
func TestRetireUnacknowledgedCaptureRemovesOnlyExactCreatedHelper(t *testing.T) {
	executor, docker, request := newFixture()
	request.Operation = Capture
	request.ExpectedCatalogInventorySHA256 = ""
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	docker.recordErr = errs.New(errs.KindStateConflict, "launch checkpoint rejected")
	launch, err := executor.Run(ctx, request, testCredential(), docker)
	if err == nil || docker.started || launch.HelperID == "" {
		t.Fatalf("expected the retained unstarted helper, got %v", err)
	}
	docker.removeErr = errs.New(errs.KindStateConflict, "remove reply was lost")
	if err := executor.RetireUnacknowledged(ctx, request); err != nil || docker.namedLookups != 1 ||
		docker.removeID != launch.HelperID || docker.removeOptions.Force || docker.removeOptions.RemoveVolumes ||
		docker.started || docker.copies != 0 {
		t.Fatalf(
			"expected name lookup followed by exact non-force retirement: id=%s options=%+v err=%v",
			docker.removeID,
			docker.removeOptions,
			err,
		)
	}
	docker.stageMissing = true
	stageInspections := docker.stageInspections
	if err := executor.RetireUnacknowledged(ctx, request); err != nil || docker.stageInspections != stageInspections {
		t.Fatalf("explicit Docker name absence should settle cleanup independently of the stage: %v", err)
	}
}

// BAK-24: transport ambiguity, a mismatched request, and evidence of any start
// must preserve the helper for further reconciliation.
func TestRetireUnacknowledgedCaptureRefusesAmbiguousOrStartedHelper(t *testing.T) {
	cases := []struct {
		name   string
		change func(*fakeEngine, *Request)
	}{
		{"transport failure", func(docker *fakeEngine, _ *Request) {
			docker.namedLookupErr = errs.New(errs.KindStateConflict, "connection refused")
		}},
		{"different point", func(_ *fakeEngine, request *Request) {
			request.PointID = "rp_01M8YJHX106BS6CKZVXYQM9FJ1"
		}},
		{"foreign labels", func(docker *fakeEngine, _ *Request) {
			delete(docker.created.Config.Labels, managedLabel)
		}},
		{"foreign volume", func(docker *fakeEngine, _ *Request) {
			docker.created.HostConfig.Mounts[0].Source = "other-attempt"
		}},
		{"created state with prior start time", func(docker *fakeEngine, _ *Request) {
			docker.helperState.StartedAt = time.Unix(600, 0).UTC().Format(time.RFC3339Nano)
		}},
		{"exited successfully", func(docker *fakeEngine, _ *Request) {
			docker.helperState.Status = "exited"
			docker.helperState.StartedAt = time.Unix(600, 0).UTC().Format(time.RFC3339Nano)
			docker.helperState.FinishedAt = time.Unix(700, 0).UTC().Format(time.RFC3339Nano)
		}},
	}
	for _, candidate := range cases {
		t.Run(candidate.name, func(t *testing.T) {
			executor, docker, request := newFixture()
			request.Operation = Capture
			request.ExpectedCatalogInventorySHA256 = ""
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			docker.recordErr = errs.New(errs.KindStateConflict, "launch checkpoint rejected")
			_, err := executor.Run(ctx, request, testCredential(), docker)
			if err == nil {
				t.Fatal("expected to retain the created helper")
			}
			candidate.change(docker, &request)
			if err := executor.RetireUnacknowledged(ctx, request); err == nil || docker.removeID != "" ||
				docker.started {
				t.Fatalf("unsafe orphan cleanup attempted: id=%s err=%v", docker.removeID, err)
			}
		})
	}
}

func testCredential() Credential {
	return Credential{User: "root", Password: []byte("test-only 'pass'\nwith quotes and newline")}
}

func newFixture() (*Executor, *fakeEngine, Request) {
	request := Request{
		Operation: Restore, TaskID: "task_01M8YJHX106BS6CKZVXYQM9FJ0", AttemptID: "try_01M8YJHX106BS6CKZVXYQM9FJ0",
		PointID: "rp_01M8YJHX106BS6CKZVXYQM9FJ0",
		Runtime: Runtime{
			ContainerID: strings.Repeat("a", 64), ImageID: "sha256:" + strings.Repeat("a", 64),
			StartedAt: time.Unix(500, 300).UTC(), ServiceID: "svc_01M8YJHX106BS6CKZVXYQM9FJ0",
			ServerUUID: "11111111-2222-3333-4444-555555555555", DataVolume: "database-data",
			IsolationNetwork: strings.Repeat("b", 64),
		},
		ToolImageReference: "mysql/mysql-shell@sha256:" + strings.Repeat("c", 64),
		ToolImageID: "sha256:" + strings.Repeat(
			"d",
			64,
		), ExpectedCatalogInventorySHA256: strings.Repeat("c", 64),
	}
	request.StagingVolume = stageSpec(request).VolumeName()
	docker := &fakeEngine{
		request: request, helperID: strings.Repeat("e", 64),
		isolation: network.Inspect{
			Network: network.Network{
				ID:       request.Runtime.IsolationNetwork,
				Driver:   "bridge",
				Scope:    "local",
				Internal: true,
			},
			Containers: map[string]network.EndpointResource{request.Runtime.ContainerID: {}},
		},
		runtime: container.InspectResponse{
			ID: request.Runtime.ContainerID, Image: request.Runtime.ImageID,
			Config: &container.Config{Labels: map[string]string{
				managedLabel: "true", "com.groundplane.service-id": request.Runtime.ServiceID, RestoreCandidateLabel: request.TaskID,
			}},
			State:      &container.State{Running: true, StartedAt: request.Runtime.StartedAt.Format(time.RFC3339Nano)},
			HostConfig: &container.HostConfig{NetworkMode: "isolated"},
			NetworkSettings: &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{
				"isolated": {NetworkID: request.Runtime.IsolationNetwork},
			}},
			Mounts: []container.MountPoint{
				{Type: mount.TypeVolume, Destination: mysqlData, Name: request.Runtime.DataVolume, RW: true},
			},
		},
	}
	return &Executor{
		engine: docker,
		validateVolume: func(_ context.Context, spec instancestage.Spec, observed instancestage.Volume) error {
			if observed.Name != spec.VolumeName() ||
				observed.Labels["com.groundplane.backup-instance.attempt"] != spec.AttemptID {
				return errs.New(errs.KindStateConflict, "changed fixture stage authority")
			}
			return nil
		},
	}, docker, request
}

type recordingInput struct {
	net.Conn
	input       []byte
	stdinClosed bool
}

func (input *recordingInput) Write(value []byte) (int, error) {
	input.input = append(input.input, value...)
	return len(value), nil
}

func (input *recordingInput) CloseWrite() error {
	input.stdinClosed = true
	return nil
}

func (*recordingInput) Close() error { return nil }

type fakeEngine struct {
	request          Request
	runtime          container.InspectResponse
	isolation        network.Inspect
	helperID         string
	created          client.ContainerCreateOptions
	wire             recordingInput
	recordErr        error
	recorded         bool
	started          bool
	replaceVolume    bool
	helperState      container.State
	removed          bool
	removeErr        error
	removeID         string
	removeOptions    client.ContainerRemoveOptions
	waits            int
	copies           int
	conflictCount    int
	extraMember      bool
	stageMissing     bool
	stageInspections int
	namedLookups     int
	namedLookupErr   error
}

func (engine *fakeEngine) ImageInspect(
	context.Context,
	string,
	...client.ImageInspectOption,
) (client.ImageInspectResult, error) {
	return client.ImageInspectResult{InspectResponse: image.InspectResponse{
		ID: engine.request.ToolImageID, Os: "linux", Architecture: "amd64",
	}}, nil
}

func (engine *fakeEngine) VolumeInspect(
	context.Context,
	string,
	client.VolumeInspectOptions,
) (client.VolumeInspectResult, error) {
	engine.stageInspections++
	if engine.stageMissing {
		return client.VolumeInspectResult{}, containerderrdefs.ErrNotFound
	}
	owner := engine.request.TaskID
	if engine.replaceVolume && engine.created.Name != "" {
		owner = "foreign"
	}
	return client.VolumeInspectResult{Volume: volume.Volume{Name: engine.request.StagingVolume, Driver: "local",
		Labels: map[string]string{
			managedLabel:     "true",
			StagingTaskLabel: owner,
			"com.groundplane.backup-instance.attempt": engine.request.AttemptID,
		},
	}}, nil
}

func (engine *fakeEngine) NetworkInspect(
	context.Context,
	string,
	client.NetworkInspectOptions,
) (client.NetworkInspectResult, error) {
	return client.NetworkInspectResult{Network: engine.isolation}, nil
}

func (engine *fakeEngine) ContainerInspect(
	_ context.Context,
	id string,
	_ client.ContainerInspectOptions,
) (client.ContainerInspectResult, error) {
	if id == engine.request.Runtime.ContainerID {
		return client.ContainerInspectResult{Container: engine.runtime}, nil
	}
	if id == helperName(engine.request) {
		engine.namedLookups++
		if engine.namedLookupErr != nil {
			return client.ContainerInspectResult{}, engine.namedLookupErr
		}
		id = engine.helperID
	}
	if engine.created.Config == nil || id != engine.helperID || engine.removed {
		return client.ContainerInspectResult{}, containerderrdefs.ErrNotFound
	}
	archive := engine.created.HostConfig.Mounts[0]
	return client.ContainerInspectResult{Container: container.InspectResponse{
		ID: engine.helperID, Image: engine.created.Config.Image, Name: "/" + engine.created.Name,
		Config: engine.created.Config, HostConfig: engine.created.HostConfig, State: &engine.helperState,
		Mounts: []container.MountPoint{
			{Type: archive.Type, Destination: archive.Target, Name: archive.Source, RW: !archive.ReadOnly},
		},
	}}, nil
}

func (engine *fakeEngine) ContainerCreate(
	_ context.Context,
	options client.ContainerCreateOptions,
) (client.ContainerCreateResult, error) {
	if engine.created.Name == options.Name && !engine.removed {
		engine.conflictCount++
		return client.ContainerCreateResult{}, containerderrdefs.ErrConflict
	}
	engine.created = options
	engine.helperState = container.State{
		Status:     "created",
		StartedAt:  time.Time{}.Format(time.RFC3339Nano),
		FinishedAt: time.Time{}.Format(time.RFC3339Nano),
	}
	return client.ContainerCreateResult{ID: engine.helperID}, nil
}

func (engine *fakeEngine) ContainerAttach(
	context.Context,
	string,
	client.ContainerAttachOptions,
) (client.ContainerAttachResult, error) {
	return client.ContainerAttachResult{HijackedResponse: client.NewHijackedResponse(&engine.wire, "")}, nil
}

func (engine *fakeEngine) ContainerWait(
	context.Context,
	string,
	client.ContainerWaitOptions,
) client.ContainerWaitResult {
	engine.waits++
	engine.helperState.Status = "exited"
	engine.helperState.Running = false
	engine.helperState.FinishedAt = time.Unix(700, 0).UTC().Format(time.RFC3339Nano)
	result := make(chan container.WaitResponse, 1)
	result <- container.WaitResponse{StatusCode: int64(engine.helperState.ExitCode)}
	return client.ContainerWaitResult{Result: result, Error: make(chan error)}
}

func (engine *fakeEngine) ContainerStart(
	context.Context,
	string,
	client.ContainerStartOptions,
) (client.ContainerStartResult, error) {
	if !engine.recorded {
		return client.ContainerStartResult{}, errs.New(errs.KindStateConflict, "no durable launch")
	}
	engine.started = true
	engine.helperState.Status = "running"
	engine.helperState.Running = true
	engine.helperState.StartedAt = time.Unix(600, 0).UTC().Format(time.RFC3339Nano)
	return client.ContainerStartResult{}, nil
}

func (engine *fakeEngine) ContainerRemove(
	_ context.Context,
	id string,
	options client.ContainerRemoveOptions,
) (client.ContainerRemoveResult, error) {
	engine.removeID, engine.removeOptions = id, options
	engine.removed = true
	return client.ContainerRemoveResult{}, engine.removeErr
}

func (engine *fakeEngine) CopyFromContainer(
	_ context.Context,
	id string,
	options client.CopyFromContainerOptions,
) (client.CopyFromContainerResult, error) {
	if id != engine.helperID || options.SourcePath != archiveRoot+"/"+ObservationName ||
		engine.helperState.Status != "exited" {
		return client.CopyFromContainerResult{}, errs.New(errs.KindStateConflict, "unexpected receipt capture")
	}
	engine.copies++
	value, err := json.Marshal(CaptureEvidence{
		ServerUUID: engine.request.Runtime.ServerUUID, SourceServerVersion: "8.4.11", BackupToolVersion: "8.4.10",
		CatalogInventorySHA256: strings.Repeat("d", 64),
	})
	if err != nil {
		return client.CopyFromContainerResult{}, err
	}
	var content bytes.Buffer
	writer := tar.NewWriter(&content)
	if err := writer.WriteHeader(&tar.Header{Name: ObservationName, Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(value))}); err != nil {
		return client.CopyFromContainerResult{}, err
	}
	if _, err := writer.Write(value); err != nil {
		return client.CopyFromContainerResult{}, err
	}
	if engine.extraMember {
		if err := writer.WriteHeader(&tar.Header{Name: "unexpected", Typeflag: tar.TypeReg, Mode: 0o600}); err != nil {
			return client.CopyFromContainerResult{}, err
		}
	}
	if err := writer.Close(); err != nil {
		return client.CopyFromContainerResult{}, err
	}
	return client.CopyFromContainerResult{Content: io.NopCloser(&content), Stat: container.PathStat{
		Name: ObservationName, Size: int64(len(value)), Mode: 0o600,
	}}, nil
}

func (*fakeEngine) Close() error { return nil }

func (engine *fakeEngine) RecordMySQLInstanceBackupLaunch(_ context.Context, launch Launch) error {
	if launch.HelperID != engine.helperID || engine.started || engine.wire.input != nil {
		return errs.New(errs.KindStateConflict, "launch recorded with wrong identity or after effects")
	}
	if engine.recordErr != nil {
		return engine.recordErr
	}
	engine.recorded = true
	return nil
}
