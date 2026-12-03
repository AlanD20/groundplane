package operatorhostexec

import (
	"context"
	"runtime"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	dockerspec "github.com/moby/docker-image-spec/specs-go/v1"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

func TestExecutorRejectsWeakenedIsolationBeforeStart(t *testing.T) {
	tests := map[string]func(*container.InspectResponse){
		"host-bound socket": func(observed *container.InspectResponse) {
			observed.Mounts = []container.MountPoint{
				{Type: mount.TypeBind, Source: "/var/run/docker.sock", Destination: "/var/run/docker.sock"},
			}
		},
		"host network":    func(observed *container.InspectResponse) { observed.HostConfig.NetworkMode = "host" },
		"privileged mode": func(observed *container.InspectResponse) { observed.HostConfig.Privileged = true },
		"inherited credential": func(observed *container.InspectResponse) {
			observed.Config.Env = append(observed.Config.Env, "CANARY_TOKEN=synthetic")
		},
		"changed reviewed command": func(observed *container.InspectResponse) {
			observed.Config.Cmd = []string{"-c", "echo different"}
		},
		"changed seccomp policy": func(observed *container.InspectResponse) {
			observed.HostConfig.SecurityOpt = []string{"no-new-privileges", "seccomp=unconfined"}
		},
	}
	for name, tamper := range tests {
		t.Run(name, func(t *testing.T) {
			engine := &boundaryEngine{tamper: tamper}
			executor, err := New(engine, "example.test/operator-shell@sha256:"+strings.Repeat("a", 64))
			if err != nil {
				t.Fatal(err)
			}
			result, err := executor.Run(t.Context(), operatorhostpolicy.Command{Script: "echo reviewed"})
			if err == nil || result != (Result{}) || !engine.removed {
				t.Fatalf("changed runtime got result %+v, error %v and cleanup %v", result, err, engine.removed)
			}
		})
	}
}

type boundaryEngine struct {
	Engine  // Attaching or starting is a test failure.
	options client.ContainerCreateOptions
	tamper  func(*container.InspectResponse)
	removed bool
}

func (*boundaryEngine) ImageInspect(
	context.Context, string, ...client.ImageInspectOption,
) (client.ImageInspectResult, error) {
	return client.ImageInspectResult{InspectResponse: image.InspectResponse{
		ID: "sha256:" + strings.Repeat("b", 64), Architecture: runtime.GOARCH, Os: "linux",
		Config: &dockerspec.DockerOCIImageConfig{},
	}}, nil
}

func (engine *boundaryEngine) ContainerCreate(
	_ context.Context, options client.ContainerCreateOptions,
) (client.ContainerCreateResult, error) {
	engine.options = options
	return client.ContainerCreateResult{ID: strings.Repeat("c", 64)}, nil
}

func (engine *boundaryEngine) ContainerInspect(
	_ context.Context, id string, _ client.ContainerInspectOptions,
) (client.ContainerInspectResult, error) {
	cfg, host := *engine.options.Config, *engine.options.HostConfig
	observed := container.InspectResponse{
		ID: strings.Repeat("c", 64), Name: "/" + engine.options.Name, Image: cfg.Image,
		Config: &cfg, HostConfig: &host, State: &container.State{Status: "created"},
	}
	if id == observed.ID {
		engine.tamper(&observed)
	}
	return client.ContainerInspectResult{Container: observed}, nil
}

func (engine *boundaryEngine) ContainerRemove(
	_ context.Context, id string, opts client.ContainerRemoveOptions,
) (client.ContainerRemoveResult, error) {
	engine.removed = id == strings.Repeat("c", 64) && opts.Force
	return client.ContainerRemoveResult{}, nil
}
