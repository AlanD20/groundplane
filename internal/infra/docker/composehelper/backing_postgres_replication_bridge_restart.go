package composehelper

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

// postgresRetirementSourceBoot selects a boot for readback only. Callers must
// still inspect the exact container, configuration, socket and storage before
// using it. Never re-seal the historical attempt with this value.
func postgresRetirementSourceBoot(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
) (time.Time, error) {
	target := scope.Source.Target
	if !validReplicationDockerID(target.ContainerID) || scope.Attempt.Deadline.IsZero() ||
		time.Now().Before(scope.Attempt.Deadline) {
		return time.Time{}, invalidReplicationProbe()
	}
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"container",
			"inspect",
			"--format",
			"{{.Id}} {{.State.Running}} {{.State.StartedAt}}",
			target.ContainerID,
		}})
	if err != nil {
		return time.Time{}, err
	}
	defer clear(result.Stdout)
	raw, ok := strings.CutPrefix(strings.TrimSpace(string(result.Stdout)), target.ContainerID+" true ")
	boot, err := time.Parse(time.RFC3339Nano, raw)
	if !ok || err != nil || boot.Before(target.StartedAt) || boot.After(time.Now()) {
		return time.Time{}, invalidReplicationProbe()
	}
	return boot.UTC(), nil
}

// A restart invalidates Docker endpoint IDs. Bind their replacements only
// after expiry, and only if every other network attribute is still identical.
// The returned spec is local to inspection. It cannot authorize forward work.
func (input PostgresReplicationPrivateBridgeRetirementInput) retirementView(
	ctx context.Context,
	commands runner.Runner,
	name string,
	attached bool,
) (PostgresReplicationPrivateBridgeSpec, PostgresReplicationPrivateBridgeRetirementPreflight, error) {
	spec, created := input.Spec, input.Created
	before := PostgresReplicationPrivateBridgeRetirementPreflight{Scope: created.Scope, NetworkID: created.NetworkID,
		CreatedReceiptRevision: input.CreatedReceiptRevision, ServingNetworksSHA256: created.ServingNetworksSHA256}
	if time.Now().Before(spec.Scope.Attempt.Deadline) || created.ServingTopologySHA256 == "" {
		return spec, before, nil
	}
	boot, err := postgresRetirementSourceBoot(ctx, commands, spec.Scope)
	if err != nil {
		return spec, before, err
	}
	if boot.Equal(spec.Scope.Source.Target.StartedAt) {
		return spec, before, nil
	}
	if !boot.After(created.ObservedAt) {
		return spec, before, invalidReplicationProbe()
	}
	spec.Scope.Source.Target.StartedAt = boot
	var endpoint string
	if attached {
		member, err := readInterruptedPostgresBridgeAttachMembership(ctx, commands, spec, name, created)
		if err != nil {
			return spec, before, err
		}
		endpoint = member.ID
	}
	exact, topology, _, err := inspectPostgresPrivateBridgeTopology(
		ctx,
		commands,
		spec,
		name,
		created.NetworkID,
		endpoint,
	)
	if err != nil || topology != created.ServingTopologySHA256 {
		return spec, before, invalidReplicationProbe()
	}
	before.ServingNetworksSHA256 = exact
	before.ServingTopologySHA256 = topology
	before.RestartedAt = boot
	return spec, before, nil
}
