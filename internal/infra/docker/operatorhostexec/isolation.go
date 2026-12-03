package operatorhostexec

import (
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

const (
	memoryBytes = 128 << 20
	pidLimit    = 32
	cpuLimit    = 250_000_000
)

func createOptions(name, image string, command operatorhostpolicy.Command) client.ContainerCreateOptions {
	executable, args := command.Executable, command.Args
	if command.Script != "" {
		executable, args = "/bin/sh", []string{"-c", command.Script}
	}
	pids := int64(pidLimit)
	return client.ContainerCreateOptions{
		Name: name,
		Config: &container.Config{
			Image: image, Hostname: "groundplane-command", User: processIdentity, WorkingDir: "/tmp",
			Env:        []string{"PATH=/usr/bin:/bin", "HOME=/tmp", "TMPDIR=/tmp", "LANG=C"},
			Entrypoint: []string{executable}, Cmd: append([]string{}, args...),
			Healthcheck:  &container.HealthConfig{Test: []string{"NONE"}},
			AttachStdout: true, AttachStderr: true,
			Labels: map[string]string{managedLabel: "true", kindLabel: operatorKind},
		},
		HostConfig: &container.HostConfig{
			NetworkMode: "none", IpcMode: container.IPCModeNone, CgroupnsMode: container.CgroupnsModePrivate,
			ReadonlyRootfs: true, CapDrop: []string{"ALL"},
			SecurityOpt:   []string{"no-new-privileges", "seccomp=builtin"},
			Tmpfs:         map[string]string{"/tmp": "rw,noexec,nosuid,nodev,size=16m,mode=1777"},
			RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyDisabled},
			LogConfig:     container.LogConfig{Type: "none"},
			Resources: container.Resources{
				Memory: memoryBytes, MemorySwap: memoryBytes, PidsLimit: &pids, NanoCPUs: cpuLimit,
				Ulimits: []*container.Ulimit{
					{Name: "core", Soft: 0, Hard: 0},
					{Name: "nofile", Soft: 256, Hard: 256},
				},
			},
		},
	}
}

func matchesBoundary(observed client.ContainerInspectResult, expected client.ContainerCreateOptions) bool {
	state := observed.Container
	host, config := state.HostConfig, state.Config
	if host == nil || config == nil || state.State == nil || state.State.Status != "created" ||
		state.Image != expected.Config.Image || state.Name != "/"+expected.Name ||
		config.User != processIdentity || config.WorkingDir != "/tmp" ||
		!slices.Equal(
			config.Entrypoint,
			expected.Config.Entrypoint,
		) || !slices.Equal(config.Cmd, expected.Config.Cmd) ||
		config.Healthcheck == nil || !slices.Equal(config.Healthcheck.Test, []string{"NONE"}) ||
		!sameEnvironment(config.Env, expected.Config.Env) || config.OpenStdin || config.Tty ||
		config.Labels[managedLabel] != "true" || config.Labels[kindLabel] != operatorKind {
		return false
	}
	if host.Privileged || !host.ReadonlyRootfs || host.NetworkMode != "none" || !host.IpcMode.IsNone() ||
		host.CgroupnsMode != container.CgroupnsModePrivate || host.PidMode != "" || host.UTSMode != "" ||
		host.UsernsMode == "host" || host.LogConfig.Type != "none" || host.RestartPolicy.Name != container.RestartPolicyDisabled ||
		len(host.Binds) != 0 || len(host.Mounts) != 0 || len(host.VolumesFrom) != 0 ||
		len(host.Devices) != 0 || len(host.DeviceRequests) != 0 || len(host.DeviceCgroupRules) != 0 ||
		len(host.CapAdd) != 0 || !slices.Equal(host.CapDrop, []string{"ALL"}) ||
		!slices.Equal(host.SecurityOpt, expected.HostConfig.SecurityOpt) ||
		host.Memory != memoryBytes || host.MemorySwap != memoryBytes || host.NanoCPUs != cpuLimit ||
		host.PidsLimit == nil || *host.PidsLimit != pidLimit ||
		len(host.Tmpfs) != 1 || host.Tmpfs["/tmp"] != expected.HostConfig.Tmpfs["/tmp"] {
		return false
	}
	return len(state.Mounts) == 0 || len(state.Mounts) == 1 &&
		state.Mounts[0].Type == mount.TypeTmpfs && state.Mounts[0].Destination == "/tmp"
}

func sameEnvironment(observed, expected []string) bool {
	observed = slices.DeleteFunc(slices.Clone(observed), func(entry string) bool {
		// Docker may supply HOSTNAME for its private UTS namespace.
		return entry == "HOSTNAME=groundplane-command"
	})
	for _, entry := range observed {
		if !strings.Contains(entry, "=") {
			return false
		}
	}
	slices.Sort(observed)
	expected = slices.Clone(expected)
	slices.Sort(expected)
	return slices.Equal(observed, expected)
}
