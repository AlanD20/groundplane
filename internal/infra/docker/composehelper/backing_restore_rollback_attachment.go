package composehelper

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// preparePostgresRollbackOriginalAttachment restores the Direct bridge config
// while both exact writers are stopped under the fresh EnableOriginal grant.
// It verifies each Docker effect before the original may start.
func preparePostgresRollbackOriginalAttachment(ctx context.Context, commands runner.Runner,
	input PostgresRollbackInspectionInput, id string,
) error {
	prior, err := validateDirectPostgresRollbackInspection(input)
	if err != nil {
		return err
	}
	if input.OriginalReplicationFence == nil || prior.Target.ContainerID != id {
		return invalidPostgresRollbackEnable()
	}
	intent := input.OriginalReplicationFence.Intent
	consumer, private := intent.Binding.Serving, intent.Private
	consumerName, err := networkname.New(consumer.Network)
	if err != nil {
		return err
	}
	commands = postgresRollbackAgentRunner{commands}
	networkID, err := inspectDirectRestoreNetwork(
		ctx,
		commands,
		consumerName,
		prior.Target.ProjectID,
		prior.Target.EnvironmentID,
	)
	if err != nil || networkID != consumer.NetworkID {
		return errs.WrapJoined(errs.KindStateConflict, invalidPostgresRollbackEnable(), err)
	}
	read := func(ctx context.Context) (string, error) {
		return readStoppedPostgresRollbackAttachment(ctx, commands, input, prior.Target, consumer, private)
	}
	attached, err := read(ctx)
	if err != nil {
		return err
	}
	if attached == private.NetworkID {
		result, disconnectErr := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: []string{
				"network",
				"disconnect",
				private.NetworkID,
				id,
			}, Timeout: 10 * time.Second, CaptureLimitBytes: 1024})
		clear(result.Stdout)
		attached, err = read(ctx)
		if err != nil || attached != "" {
			return errs.WrapJoined(errs.KindStateConflict, invalidPostgresRollbackEnable(), disconnectErr, err)
		}
	}
	if attached == consumer.NetworkID {
		return ctx.Err()
	}
	if attached != "" || ctx.Err() != nil {
		return errs.WrapJoined(errs.KindStateConflict, invalidPostgresRollbackEnable(), ctx.Err())
	}
	result, connectErr := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"network",
			"connect",
			"--alias=" + backingendpoint.New(prior.Target.ServiceID),
			consumer.NetworkID,
			id,
		},
		Timeout: 10 * time.Second, CaptureLimitBytes: 1024})
	clear(result.Stdout)
	attached, err = read(ctx)
	if err != nil || attached != consumer.NetworkID {
		return errs.WrapJoined(errs.KindStateConflict, invalidPostgresRollbackEnable(), connectErr, err)
	}
	return ctx.Err()
}

func readStoppedPostgresRollbackAttachment(
	ctx context.Context,
	commands runner.Runner,
	input PostgresRollbackInspectionInput,
	target backingchange.FenceTarget,
	consumer, private backingchange.PostgresReplicationEndpoint,
) (string, error) {
	actual, err := readManagedPostgresStartedContainer(ctx, commands, target.ContainerID)
	if err != nil {
		return "", err
	}
	consumerName, err := networkname.New(consumer.Network)
	privateName, privateErr := networkname.New(private.Network)
	state := actual.State
	if err != nil || privateErr != nil || actual.ID != target.ContainerID || actual.Image != target.ImageID ||
		actual.Labels["com.docker.compose.config-hash"] != input.OriginalReplication.ConfigHash || state == nil ||
		state.Status != "exited" || state.Running || state.Paused || state.Restarting || state.Dead || state.OOMKilled ||
		state.PID != 0 || state.ExitCode != 0 || !state.StartedAt.Equal(target.StartedAt) || !state.FinishedAt.Equal(input.Original.StoppedAt) ||
		actual.RestartName != "no" || actual.Privileged || actual.PublishAllPorts || len(actual.Bindings) != 0 ||
		actual.Network != consumerName || actual.SandboxID != "" || actual.SandboxKey != "" || len(actual.Networks) > 1 {
		return "", invalidPostgresRollbackEnable()
	}
	for name, endpoint := range actual.Networks {
		if endpoint == nil || endpoint.EndpointID != "" || endpoint.IPAddress != "" ||
			endpoint.GlobalIPv6Address != "" {
			return "", invalidPostgresRollbackEnable()
		}
		switch {
		case name == privateName && endpoint.NetworkID == private.NetworkID:
			return private.NetworkID, ctx.Err()
		case name == consumerName && (endpoint.NetworkID == "" || endpoint.NetworkID == consumer.NetworkID) &&
			slices.Contains(endpoint.Aliases, backingendpoint.New(target.ServiceID)):
			// A stopped container can have a name-only network attachment.
			// Recheck the live Docker network identity before accepting it.
			id, err := inspectDirectRestoreNetwork(ctx, commands, name, target.ProjectID, target.EnvironmentID)
			if err != nil || id != consumer.NetworkID {
				return "", invalidPostgresRollbackEnable()
			}
			return consumer.NetworkID, ctx.Err()
		default:
			return "", invalidPostgresRollbackEnable()
		}
	}
	return "", ctx.Err()
}
