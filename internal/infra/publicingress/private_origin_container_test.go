package publicingress

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

func TestPrivateOriginContainerResumesOnlyItsCapturedRuntime(t *testing.T) {
	wanted := privateOriginTestContainerOptions()
	engine := &privateOriginTestEngine{startErr: io.ErrUnexpectedEOF}
	preflight := func() error { return nil }
	if _, err := ensurePrivateOriginContainer(t.Context(), engine, wanted, preflight); err == nil ||
		engine.creates != 1 || engine.starts != 1 || engine.observed.State.Running {
		t.Fatal("interrupted start did not preserve exactly one created container")
	}
	id := engine.observed.ID
	engine.startErr = nil
	if resumed, err := ensurePrivateOriginContainer(t.Context(), engine, wanted, preflight); err != nil ||
		resumed != id ||
		engine.creates != 1 ||
		engine.starts != 2 ||
		!engine.observed.State.Running {
		t.Fatal("retry did not resume the same captured container")
	}
	if adopted, err := ensurePrivateOriginContainer(t.Context(), engine, wanted, func() error { return io.ErrClosedPipe }); err != nil ||
		adopted != id ||
		engine.creates != 1 ||
		engine.starts != 2 {
		t.Fatal("an already running exact container was not adopted without mutation")
	}
}

func TestPrivateOriginContainerRefusesDriftWithoutTouchingRunningContainer(t *testing.T) {
	for _, change := range []struct {
		name string
		edit func(*container.InspectResponse)
	}{
		{"stale staged binding", func(observed *container.InspectResponse) {
			observed.Config.Labels[privateOriginOwner] = strings.Repeat("f", 64)
		}},
		{"Docker socket mount", func(observed *container.InspectResponse) {
			observed.Mounts = append(observed.Mounts, container.MountPoint{
				Type: mount.TypeBind, Source: "/var/run/docker.sock", Destination: "/var/run/docker.sock",
			})
		}},
		{"injected credential environment", func(observed *container.InspectResponse) {
			observed.Config.Env = append(observed.Config.Env, "GROUNDPLANE_EXAMPLE_TOKEN=unexpected")
		}},
		{"writable state bind", func(observed *container.InspectResponse) { observed.Mounts[0].RW = true }},
		{"recursive state mount", func(observed *container.InspectResponse) {
			observed.HostConfig.Mounts[0].BindOptions.NonRecursive = false
		}},
		{"host PID share", func(observed *container.InspectResponse) { observed.HostConfig.PidMode = "host" }},
		{"substituted image", func(observed *container.InspectResponse) {
			observed.Image = "sha256:" + strings.Repeat("f", 64)
		}},
	} {
		t.Run(change.name, func(t *testing.T) {
			wanted := privateOriginTestContainerOptions()
			engine := &privateOriginTestEngine{
				observed: privateOriginTestInspection(privateOriginTestContainerOptions()),
			}
			engine.observed.State = &container.State{Status: container.StateRunning, Running: true}
			change.edit(&engine.observed)
			if _, err := ensurePrivateOriginContainer(t.Context(), engine, wanted, func() error { return nil }); err == nil ||
				engine.creates != 0 ||
				engine.starts != 0 ||
				!engine.observed.State.Running {
				t.Fatal("runtime drift was adopted or triggered a mutation")
			}
		})
	}
}

type privateOriginTestEngine struct {
	observed container.InspectResponse
	creates  int
	starts   int
	startErr error
}

func (engine *privateOriginTestEngine) ContainerInspect(context.Context, string, client.ContainerInspectOptions,
) (client.ContainerInspectResult, error) {
	if engine.observed.ID == "" {
		return client.ContainerInspectResult{}, errdefs.ErrNotFound
	}
	return client.ContainerInspectResult{Container: engine.observed}, nil
}

func (engine *privateOriginTestEngine) ContainerCreate(_ context.Context, options client.ContainerCreateOptions,
) (client.ContainerCreateResult, error) {
	engine.creates++
	engine.observed = privateOriginTestInspection(options)
	return client.ContainerCreateResult{ID: engine.observed.ID}, nil
}

func (engine *privateOriginTestEngine) ContainerStart(_ context.Context, id string, _ client.ContainerStartOptions,
) (client.ContainerStartResult, error) {
	engine.starts++
	if engine.startErr != nil || id != engine.observed.ID {
		return client.ContainerStartResult{}, io.ErrUnexpectedEOF
	}
	engine.observed.State = &container.State{Status: container.StateRunning, Running: true}
	return client.ContainerStartResult{}, nil
}

func privateOriginTestContainerOptions() client.ContainerCreateOptions {
	return privateOriginContainerOptions("hst_test", "sha256:"+strings.Repeat("a", 64), "/private/state",
		strings.Repeat("b", 64), []string{"DOCKER_HOST=", "PATH=/usr/local/bin"})
}

func privateOriginTestInspection(options client.ContainerCreateOptions) container.InspectResponse {
	return container.InspectResponse{
		ID: strings.Repeat("c", 64), Image: options.Config.Image, Name: "/" + options.Name,
		Path: options.Config.Entrypoint[0], Args: options.Config.Cmd,
		Config: options.Config, HostConfig: options.HostConfig, State: &container.State{Status: container.StateCreated},
		Mounts: []container.MountPoint{{
			Type: mount.TypeBind, Source: options.HostConfig.Mounts[0].Source,
			Destination: PrivateOriginStateRoot, Propagation: mount.PropagationRPrivate,
		}},
	}
}
