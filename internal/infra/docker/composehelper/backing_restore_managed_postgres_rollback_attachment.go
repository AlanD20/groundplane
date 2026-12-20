package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

// The forward fence detached the original from the serving bridge. Restore
// its fixed address only under the start grant, while both writers are fenced.
func attachManagedRollbackOriginal(ctx context.Context, commands runner.Runner,
	saved executionplan.ManagedPostgresRollbackAssignment, confirm func() error,
) error {
	id := saved.Original.Primary.ContainerID
	private, serving := saved.Authority.Retirement.Private(), saved.Authority.Retirement.Serving()
	read := func() (string, error) {
		if err := confirm(); err != nil {
			return "", err
		}
		actual, err := readManagedPostgresStartedContainer(ctx, commands, id)
		if err != nil {
			return "", err
		}
		return managedRollbackAttachment(actual, saved)
	}
	update := func(args ...string) (string, error) {
		result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{
			Name: DockerExecutable, Args: args, Timeout: 10 * time.Second, CaptureLimitBytes: 1024,
		})
		clear(result.Stdout)
		if err != nil {
			return "", err
		}
		return read()
	}
	attached, err := read()
	if err != nil {
		return err
	}
	if attached == private.NetworkID {
		attached, err = update("network", "disconnect", private.NetworkID, id)
		if err != nil || attached != "" {
			return invalidManagedPostgresRollbackOriginalStart()
		}
	}
	if attached == "" {
		attached, err = update("network", "connect", "--ip="+serving.Address.String(), serving.NetworkID, id)
	}
	if err != nil || attached != serving.NetworkID {
		return invalidManagedPostgresRollbackOriginalStart()
	}
	return ctx.Err()
}

func managedRollbackAttachment(actual managedPostgresStartedContainer,
	saved executionplan.ManagedPostgresRollbackAssignment,
) (string, error) {
	target := saved.Original.Primary
	private, serving := saved.Authority.Retirement.Private(), saved.Authority.Retirement.Serving()
	upstream, err := networkname.New(serving.Network)
	bridge, privateErr := networkname.New(private.Network)
	state := actual.State
	if err != nil || privateErr != nil || private.Validate() != nil || serving.Validate() != nil ||
		actual.ID != target.ContainerID || actual.Image != target.ImageID ||
		actual.Labels["com.docker.compose.config-hash"] != saved.Authority.Retirement.Isolation.Intent.Original.ConfigHash ||
		state == nil || state.Status != "exited" || state.Running || state.Paused || state.Restarting || state.Dead ||
		state.OOMKilled || state.PID != 0 || state.ExitCode != 0 || !state.StartedAt.Equal(target.StartedAt) ||
		!state.FinishedAt.Equal(saved.OriginalFence.FinishedAt) || actual.RestartName != "no" ||
		actual.Privileged || actual.PublishAllPorts || len(actual.Bindings) != 0 || actual.Network != upstream ||
		actual.SandboxID != "" || actual.SandboxKey != "" || len(actual.Networks) > 1 {
		return "", invalidManagedPostgresRollbackOriginal()
	}
	for name, endpoint := range actual.Networks {
		if endpoint == nil || endpoint.IPAMConfig == nil || endpoint.IPAMConfig.IPv6Address != "" ||
			len(endpoint.IPAMConfig.LinkLocalIPs) != 0 || endpoint.EndpointID != "" ||
			endpoint.IPAddress != "" || endpoint.GlobalIPv6Address != "" {
			return "", invalidManagedPostgresRollbackOriginal()
		}
		expected := private
		if name == upstream {
			expected = serving
		} else if name != bridge {
			return "", invalidManagedPostgresRollbackOriginal()
		}
		// Docker records only the network name until the stopped container
		// starts. The surrounding route check pins that name to the serving ID.
		pending := name == upstream && endpoint.NetworkID == ""
		if !pending && endpoint.NetworkID != expected.NetworkID ||
			endpoint.IPAMConfig.IPv4Address != expected.Address.String() {
			return "", invalidManagedPostgresRollbackOriginal()
		}
		return expected.NetworkID, nil
	}
	return "", nil
}
