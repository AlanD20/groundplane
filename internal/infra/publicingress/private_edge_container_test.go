package publicingress

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

func TestPrivateEdgeContainerAdoptsAndFencesItsProcess(t *testing.T) {
	wanted := privateEdgeTestOptions()
	engine := &privateEdgeTestEngine{}
	observed, err := ensurePrivateEdgeContainer(t.Context(), engine, wanted, func() error { return nil })
	if err != nil || observed.ID != engine.observed.ID || observed.PID != 37 || engine.creates != 1 ||
		engine.starts != 1 {
		t.Fatalf("first start did not capture the exact process: %+v, %v", observed, err)
	}
	adopted, err := ensurePrivateEdgeContainer(t.Context(), engine, wanted, func() error { return io.ErrClosedPipe })
	if err != nil || adopted != observed || engine.creates != 1 || engine.starts != 1 {
		t.Fatalf("exact running private edge was not adopted unchanged: %+v, %v", adopted, err)
	}
	engine.observed.State.StartedAt = "2026-11-28T04:00:01Z"
	restarted, err := inspectRunningPrivateEdge(t.Context(), engine, wanted, observed.ID)
	if err != nil || restarted.ID != observed.ID || restarted == observed {
		t.Fatal("before/after observation cannot distinguish a restart using the same container ID and PID")
	}
	engine.observed.ID = strings.Repeat("d", 64)
	if _, err := inspectRunningPrivateEdge(t.Context(), engine, wanted, observed.ID); err == nil {
		t.Fatal("recognized a different container as the captured process")
	}
}

func TestPrivateEdgeContainerRefusesUnexpectedMounts(t *testing.T) {
	for _, check := range []struct {
		name   string
		mutate func(*container.InspectResponse)
	}{
		{"writable Caddy state", func(actual *container.InspectResponse) { actual.Mounts[1].RW = true }},
		{"observation directory exposed through host bind", func(actual *container.InspectResponse) {
			actual.HostConfig.Mounts[2].Type = mount.TypeBind
		}},
		{"observation directory allows other users", func(actual *container.InspectResponse) {
			actual.HostConfig.Mounts[2].TmpfsOptions.Mode = 0o777
		}},
		{"extra credentials mount", func(actual *container.InspectResponse) {
			actual.Mounts = append(actual.Mounts, container.MountPoint{
				Type: mount.TypeBind, Source: "/var/run/docker.sock", Destination: "/var/run/docker.sock",
			})
		}},
	} {
		t.Run(check.name, func(t *testing.T) {
			engine := &privateEdgeTestEngine{}
			wanted := privateEdgeTestOptions()
			if _, err := ensurePrivateEdgeContainer(t.Context(), engine, privateEdgeTestOptions(), func() error { return nil }); err != nil {
				t.Fatal(err)
			}
			check.mutate(&engine.observed)
			if _, err := ensurePrivateEdgeContainer(t.Context(), engine, wanted, func() error { return nil }); err == nil ||
				engine.creates != 1 ||
				engine.starts != 1 ||
				!engine.observed.State.Running {
				t.Fatal("adopted a mount mismatch or modified the existing runtime")
			}
		})
	}
}

type privateEdgeTestEngine struct{ privateOriginTestEngine }

func (engine *privateEdgeTestEngine) ContainerCreate(ctx context.Context, wanted client.ContainerCreateOptions,
) (client.ContainerCreateResult, error) {
	result, err := engine.privateOriginTestEngine.ContainerCreate(ctx, wanted)
	if err != nil {
		return result, err
	}
	engine.observed.Mounts[0].Destination = PrivateEdgeStateRoot
	engine.observed.Mounts = append(engine.observed.Mounts, container.MountPoint{
		Type: mount.TypeBind, Source: wanted.HostConfig.Mounts[1].Source, Destination: RelayStateRoot,
		Propagation: mount.PropagationRPrivate,
	})
	return result, nil
}

func (engine *privateEdgeTestEngine) ContainerStart(
	ctx context.Context,
	id string,
	options client.ContainerStartOptions,
) (client.ContainerStartResult, error) {
	result, err := engine.privateOriginTestEngine.ContainerStart(ctx, id, options)
	if err != nil {
		return result, err
	}
	engine.observed.State.Pid, engine.observed.State.StartedAt = 37, "2026-11-28T04:00:00Z"
	return result, nil
}

func privateEdgeTestOptions() client.ContainerCreateOptions {
	return privateEdgeContainerOptions("hst_test", "sha256:"+strings.Repeat("a", 64), "/edge/state", "/caddy/state",
		strings.Repeat("b", 64), []string{"DOCKER_HOST=", "PATH=/usr/local/bin"})
}
