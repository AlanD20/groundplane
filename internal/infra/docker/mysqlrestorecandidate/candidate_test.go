package mysqlrestorecandidate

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

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/api/types/volume"
	"github.com/moby/moby/client"
)

const fixtureUUID = "11111111-2222-3333-4444-555555555555"

// BAK-22, BAK-24: creating private resources is safe before persistence. A
// candidate must never start nor receive the secret until the boot is durable.
func TestPrepareFencesBootstrapUntilExactLaunchIsRecorded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	request := fixtureRequest()
	password := []byte(strings.Repeat("q", 43))
	executor, docker, _ := fixtureExecutor()
	checkpointErr := errs.New(errs.KindStateConflict, "checkpoint response unavailable")
	launch, _, err := executor.Prepare(
		ctx,
		request,
		password,
		func(context.Context, Launch) error { return checkpointErr },
	)
	if err != checkpointErr || launch.ContainerID != docker.containerID || docker.started ||
		len(docker.input.data) != 0 {
		t.Fatalf("failed launch acknowledgement changed serving state: launch=%+v err=%v", launch, err)
	}
	if _, err := executor.ResumeBoot(ctx, request, launch, password); err == nil || docker.started {
		t.Fatal("resuming a created-only candidate sent another bootstrap")
	}
	if _, _, err := executor.Prepare(ctx, request, password, docker.record); err == nil || docker.started {
		t.Fatal("a second prepare reused a created candidate")
	}

	executor, docker, commands := fixtureExecutor()
	launch, evidence, err := executor.Prepare(ctx, request, password, docker.record)
	if err != nil || !docker.recorded || !docker.started || launch.ContainerID != docker.containerID ||
		evidence.Runtime.ServerUUID != fixtureUUID || evidence.ServerVersion != "8.4.11" ||
		string(docker.input.data) != string(password)+"\n" || !docker.input.closedWrite {
		t.Fatalf("no authenticated boot from the recorded candidate: %+v, %v", evidence, err)
	}
	encoded, err := json.Marshal(docker.options)
	if err != nil || strings.Contains(string(encoded), string(password)) ||
		strings.Contains(strings.Join(commands.Calls[0].Args, " "), string(password)) {
		t.Fatal("bootstrap secret escaped its input channel")
	}
	loader, err := executor.RestoreRequest(
		ctx,
		request,
		launch,
		evidence,
		"mysql/mysql-shell@sha256:"+strings.Repeat("b", 64),
		"sha256:"+strings.Repeat("f", 64),
		nil,
	)
	if err != nil || loader.Runtime.DataVolume == loader.StagingVolume ||
		loader.ExpectedCatalogInventorySHA256 != request.ExpectedCatalogInventorySHA256 || loader.Runtime.IsolationNetwork != launch.NetworkID {
		t.Fatalf("loader did not target separate and sealed candidate data: %+v, %v", loader, err)
	}
	docker.networkPeers["foreign"] = network.EndpointResource{}
	if _, err := executor.RestoreRequest(ctx, request, launch, evidence, loader.ToolImageReference, loader.ToolImageID, nil); err == nil {
		t.Fatal("a loader was admitted with an application endpoint on its network")
	}
}

// BAK-22: the recovered candidate evidence requires the same loader receipt,
// the same live server UUID and the approved consumer's authentication.
func TestVerifyRestoredRequiresExactLoaderAndIsolatedConsumerProof(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	request := fixtureRequest()
	password := []byte(strings.Repeat("p", 43))
	executor, docker, commands := fixtureExecutor()
	launch, boot, err := executor.Prepare(ctx, request, password, docker.record)
	if err != nil {
		t.Fatal(err)
	}
	load, err := executor.RestoreRequest(
		ctx,
		request,
		launch,
		boot,
		"mysql/mysql-shell@sha256:"+strings.Repeat("b", 64),
		"sha256:"+strings.Repeat("f", 64),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	loaderLaunch := mysqlinstancebackup.Launch{HelperID: strings.Repeat("c", 64), Request: load}
	var observedLoad mysqlinstancebackup.Request
	verifier := fakeLoadVerifier(
		func(_ context.Context, supplied mysqlinstancebackup.Request, started mysqlinstancebackup.Launch) error {
			if started.HelperID != loaderLaunch.HelperID {
				return errs.New(errs.KindStateConflict, "unexpected loader proof")
			}
			observedLoad = supplied
			return nil
		},
	)
	changed := load
	changed.Runtime.ServerUUID = "11111111-2222-3333-4444-555555555556"
	if _, err := executor.VerifyRestored(ctx, request, launch, boot, password, verifier, changed, loaderLaunch); err == nil ||
		observedLoad.Operation != "" {
		t.Fatal("replacement loader authority was accepted")
	}
	commands.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
		if slicesLast(options.Args) == "gp_user" {
			return runner.Result{Stdout: []byte("gp_data\tgp_user\nSsl_cipher\tTLS_AES_256_GCM_SHA384\n")}, nil
		}
		return runner.Result{Stdout: []byte("8.4.11\t" + fixtureUUID + "\t0\t127.0.0.1\tOFF\t1\t1\t2\n")}, nil
	}
	verified, err := executor.VerifyRestored(ctx, request, launch, boot, password, verifier, load, loaderLaunch)
	if err != nil || !sameLoadRequest(load, observedLoad) || verified.UserDatabases != 2 {
		t.Fatalf("candidate verification missed the authenticated loader and runtime: %+v, %v", verified, err)
	}
	approved := ConsumerProbe{Database: "gp_data", User: "gp_user", Password: []byte("consumer-secret")}
	if err := executor.VerifyConsumer(ctx, request, launch, verified, approved); err != nil {
		t.Fatal(err)
	}
	approved.Database = "wrong_data"
	if err := executor.VerifyConsumer(ctx, request, launch, verified, approved); err == nil {
		t.Fatal("an unrelated consumer database was accepted")
	}
}

func slicesLast(values []string) string { return values[len(values)-1] }

type fakeLoadVerifier func(context.Context, mysqlinstancebackup.Request, mysqlinstancebackup.Launch) error

func (verify fakeLoadVerifier) VerifyRestore(
	ctx context.Context,
	request mysqlinstancebackup.Request,
	launch mysqlinstancebackup.Launch,
) error {
	return verify(ctx, request, launch)
}

func fixtureRequest() Request {
	return Request{TaskID: "task_01M8YJHX106BS6CKZVXYQM9FJ0", AttemptID: "try_01M8YJHX106BS6CKZVXYQM9FJ0",
		PointID: "rp_01M8YJHX106BS6CKZVXYQM9FJ0", ServiceID: "svc_01M8YJHX106BS6CKZVXYQM9FJ0", ImageReference: "mysql:8.4.11@sha256:" + strings.Repeat("a", 64),
		ImageID: "sha256:" + strings.Repeat("b", 64), ExpectedCatalogInventorySHA256: strings.Repeat("d", 64)}
}

func fixtureExecutor() (*Executor, *fakeDocker, *runner.FakeRunner) {
	docker := &fakeDocker{
		containerID:  strings.Repeat("e", 64),
		networkID:    strings.Repeat("f", 64),
		networkPeers: map[string]network.EndpointResource{},
	}
	commands := runner.NewFake()
	commands.RunFunc = func(context.Context, runner.RunCmdOpts) (runner.Result, error) {
		return runner.Result{Stdout: []byte("8.4.11\t" + fixtureUUID + "\t0\t127.0.0.1\tOFF\t1\t1\t0\n")}, nil
	}
	return &Executor{docker: docker, commands: commands}, docker, commands
}

type candidateInput struct {
	net.Conn
	data        []byte
	closedWrite bool
}

func (input *candidateInput) Write(value []byte) (int, error) {
	input.data = append(input.data, value...)
	return len(value), nil
}
func (input *candidateInput) CloseWrite() error { input.closedWrite = true; return nil }
func (*candidateInput) Close() error            { return nil }

type fakeDocker struct {
	containerID, networkID, networkName string
	data                                volume.Volume
	networkOptions                      client.NetworkCreateOptions
	networkPeers                        map[string]network.EndpointResource
	options                             client.ContainerCreateOptions
	input                               candidateInput
	recorded, started                   bool
	stopped                             bool
	log                                 string
}

func (*fakeDocker) ImageInspect(
	context.Context,
	string,
	...client.ImageInspectOption,
) (client.ImageInspectResult, error) {
	return client.ImageInspectResult{
		InspectResponse: image.InspectResponse{ID: fixtureRequest().ImageID, Os: "linux", Architecture: "amd64"},
	}, nil
}

func (engine *fakeDocker) NetworkCreate(
	_ context.Context,
	name string,
	options client.NetworkCreateOptions,
) (client.NetworkCreateResult, error) {
	engine.networkName, engine.networkOptions = name, options
	return client.NetworkCreateResult{ID: engine.networkID}, nil
}

func (engine *fakeDocker) NetworkInspect(
	_ context.Context,
	name string,
	_ client.NetworkInspectOptions,
) (client.NetworkInspectResult, error) {
	if engine.networkName == "" {
		return client.NetworkInspectResult{}, containerderrdefs.ErrNotFound
	}
	return client.NetworkInspectResult{Network: network.Inspect{Network: network.Network{
		ID: engine.networkID, Name: engine.networkName, Driver: engine.networkOptions.Driver,
		Scope: engine.networkOptions.Scope, Internal: engine.networkOptions.Internal, Labels: engine.networkOptions.Labels,
	}, Containers: engine.networkPeers}}, nil
}

func (engine *fakeDocker) VolumeCreate(
	_ context.Context,
	options client.VolumeCreateOptions,
) (client.VolumeCreateResult, error) {
	engine.data = volume.Volume{Name: options.Name, Scope: "local", Driver: options.Driver, Labels: options.Labels,
		Mountpoint: "/var/lib/docker/volumes/" + options.Name + "/_data", CreatedAt: time.Unix(650, 0).UTC().Format(time.RFC3339)}
	return client.VolumeCreateResult{Volume: engine.data}, nil
}

func (engine *fakeDocker) VolumeInspect(
	context.Context,
	string,
	client.VolumeInspectOptions,
) (client.VolumeInspectResult, error) {
	if engine.data.Name == "" {
		return client.VolumeInspectResult{}, containerderrdefs.ErrNotFound
	}
	return client.VolumeInspectResult{Volume: engine.data}, nil
}

func (engine *fakeDocker) ContainerCreate(
	_ context.Context,
	options client.ContainerCreateOptions,
) (client.ContainerCreateResult, error) {
	engine.options = options
	return client.ContainerCreateResult{ID: engine.containerID}, nil
}

func (engine *fakeDocker) ContainerAttach(
	context.Context,
	string,
	client.ContainerAttachOptions,
) (client.ContainerAttachResult, error) {
	return client.ContainerAttachResult{HijackedResponse: client.NewHijackedResponse(&engine.input, "")}, nil
}

func (engine *fakeDocker) ContainerStart(
	context.Context,
	string,
	client.ContainerStartOptions,
) (client.ContainerStartResult, error) {
	if !engine.recorded {
		return client.ContainerStartResult{}, errs.New(errs.KindStateConflict, "boot checkpoint not recorded")
	}
	engine.started = true
	engine.networkPeers[engine.containerID] = network.EndpointResource{}
	return client.ContainerStartResult{}, nil
}

func (engine *fakeDocker) ContainerInspect(
	context.Context,
	string,
	client.ContainerInspectOptions,
) (client.ContainerInspectResult, error) {
	if engine.options.Config == nil {
		return client.ContainerInspectResult{}, containerderrdefs.ErrNotFound
	}
	zero := time.Time{}.Format(time.RFC3339Nano)
	state := &container.State{Status: "created", StartedAt: zero, FinishedAt: zero}
	settings := &container.NetworkSettings{}
	if engine.started {
		state.Status, state.Running = "running", true
		state.StartedAt = time.Unix(700, 0).UTC().Format(time.RFC3339Nano)
		settings.Networks = map[string]*network.EndpointSettings{engine.networkName: {NetworkID: engine.networkID}}
	}
	if engine.stopped {
		state.Status, state.Running = "exited", false
		state.FinishedAt = time.Unix(900, 0).UTC().Format(time.RFC3339Nano)
	}
	return client.ContainerInspectResult{Container: container.InspectResponse{
		ID: engine.containerID, Name: "/" + engine.options.Name, Image: engine.options.Config.Image,
		Config: engine.options.Config, HostConfig: engine.options.HostConfig, State: state, NetworkSettings: settings,
		Mounts: []container.MountPoint{
			{
				Type:        mount.TypeVolume,
				Name:        engine.data.Name,
				Source:      engine.data.Mountpoint,
				Destination: dataPath,
				RW:          true,
			},
		},
	}}, nil
}

func (engine *fakeDocker) CopyFromContainer(
	_ context.Context,
	id string,
	options client.CopyFromContainerOptions,
) (client.CopyFromContainerResult, error) {
	if id != engine.containerID || options.SourcePath != dataPath+"/"+handoffLogName || engine.log == "" {
		return client.CopyFromContainerResult{}, containerderrdefs.ErrNotFound
	}
	var data bytes.Buffer
	writer := tar.NewWriter(&data)
	header := &tar.Header{Name: handoffLogName, Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(engine.log))}
	if err := writer.WriteHeader(header); err != nil {
		return client.CopyFromContainerResult{}, err
	}
	if _, err := writer.Write([]byte(engine.log)); err != nil {
		return client.CopyFromContainerResult{}, err
	}
	if err := writer.Close(); err != nil {
		return client.CopyFromContainerResult{}, err
	}
	return client.CopyFromContainerResult{Content: io.NopCloser(&data),
		Stat: container.PathStat{Name: header.Name, Mode: 0o600, Size: header.Size}}, nil
}

func (*fakeDocker) Close() error { return nil }

func (engine *fakeDocker) record(_ context.Context, launch Launch) error {
	if engine.started || launch.ContainerID != engine.containerID || launch.NetworkID != engine.networkID ||
		launch.DataVolume != engine.data.Name {
		return errs.New(errs.KindStateConflict, "unexpected prepared launch")
	}
	engine.recorded = true
	return nil
}
