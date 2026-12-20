package composehelper

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PreparePostgresReplicationPrivateBridgeCreate positively checks the exact
// name is unused and captures the serving primary's existing Docker networks.
func PreparePostgresReplicationPrivateBridgeCreate(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
) (PostgresReplicationPrivateBridgePreflight, error) {
	return preparePostgresPrivateBridgeCreate(ctx, taskRunner, spec, nil)
}

// PlanPostgresReplicationPrivateBridgeCreate returns a single closed create
// command after checking a fresh committed grant and rechecking absence.
// The Agent parent remains responsible for one dispatch before grant expiry.
func PlanPostgresReplicationPrivateBridgeCreate(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	grant PostgresReplicationPrivateBridgeGrant,
) (runner.RunCmdOpts, error) {
	if _, err := preparePostgresPrivateBridgeCreate(ctx, taskRunner, spec, &grant); err != nil {
		return runner.RunCmdOpts{}, err
	}
	name, _, err := openPostgresPrivateBridgeSpec(spec)
	if err != nil {
		return runner.RunCmdOpts{}, err
	}
	args := []string{
		"network",
		"create",
		"--driver=bridge",
		"--internal",
		"--scope=local",
		"--ipv4=true",
		"--ipv6=false",
		"--opt=" + postgresPrivateBridgeGatewayMode + "=isolated",
		"--subnet=" + spec.Subnet.String(),
		"--gateway=" + spec.Gateway.String(),
	}
	labels := postgresPrivateBridgeLabels(spec)
	for _, key := range slices.Sorted(maps.Keys(labels)) {
		args = append(args, "--label="+key+"="+labels[key])
	}
	return runner.RunCmdOpts{Name: DockerExecutable, Args: append(args, name), CaptureLimitBytes: 1024}, nil
}

func preparePostgresPrivateBridgeCreate(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	grant *PostgresReplicationPrivateBridgeGrant,
) (PostgresReplicationPrivateBridgePreflight, error) {
	var zero PostgresReplicationPrivateBridgePreflight
	ctx, cancel, name, scope, err := privateBridgeReadContext(ctx, taskRunner, spec)
	if err != nil {
		return zero, err
	}
	defer cancel()
	if grant != nil {
		if !validPostgresPrivateBridgeGrant(spec, scope, *grant, PostgresReplicationBridgeCreate, time.Now(), true) {
			return zero, invalidReplicationProbe()
		}
		var expire context.CancelFunc
		ctx, expire = context.WithDeadline(ctx, grant.ExpiresAt)
		defer expire()
	}
	digest, sourceName, err := inspectPostgresPrivateBridgeSource(ctx, taskRunner, spec, name, "", "")
	if err != nil {
		return zero, err
	}
	if err := inspectPrivateReplicationBridgeConsumers(ctx, taskRunner, PostgresReplicationStandbyInput{Scope: spec.Scope}, name, strings.TrimPrefix(sourceName, "/"), nil); err != nil {
		return zero, err
	}
	if err := requireListedPostgresPrivateBridge(ctx, taskRunner, name, ""); err != nil {
		return zero, err
	}
	finalDigest, finalSource, err := inspectPostgresPrivateBridgeSource(ctx, taskRunner, spec, name, "", "")
	if err != nil || finalDigest != digest || finalSource != sourceName {
		return zero, invalidReplicationProbe()
	}
	observed := PostgresReplicationPrivateBridgePreflight{Action: PostgresReplicationBridgeCreate, Scope: scope,
		Source: spec.Scope.Source.Generation, ServingNetworksSHA256: digest, ObservedAt: time.Now().UTC()}
	if ctx.Err() != nil || grant != nil && !samePostgresPrivateBridgePreflight(observed, *grant) {
		return zero, invalidReplicationProbe()
	}
	return observed, nil
}

// ObserveCreatedPostgresReplicationPrivateBridge requires the exact full ID
// returned by Docker Create or retained in durable evidence. An unknown ID
// cannot be recovered for mutation by discovering another network's name.
func ObserveCreatedPostgresReplicationPrivateBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	grant PostgresReplicationPrivateBridgeGrant,
	id string,
) (PostgresReplicationCreatedPrivateBridge, error) {
	var zero PostgresReplicationCreatedPrivateBridge
	ctx, cancel, name, scope, err := privateBridgeReadContext(ctx, taskRunner, spec)
	if err != nil {
		return zero, err
	}
	defer cancel()
	if !validReplicationDockerID(id) ||
		!validPostgresPrivateBridgeGrant(spec, scope, grant, PostgresReplicationBridgeCreate, time.Now(), false) {
		return zero, invalidReplicationProbe()
	}
	return observeCreatedPostgresPrivateBridge(ctx, taskRunner, spec, grant, id, name, scope)
}

// RecoverCreatedPostgresReplicationPrivateBridge reobserves a full Docker ID
// retained before process replacement. The observation can outlive the
// original deadline, but Create must have happened inside its original grant.
func RecoverCreatedPostgresReplicationPrivateBridge(ctx context.Context, taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec, grant PostgresReplicationPrivateBridgeGrant, id string,
) (PostgresReplicationCreatedPrivateBridge, error) {
	name, scope, err := openPostgresPrivateBridgeSpec(spec)
	if err != nil || ctx == nil || ctx.Err() != nil || taskRunner == nil || !grant.Replay ||
		grant.AdmittedAt.After(time.Now()) || !validReplicationDockerID(id) ||
		!validPostgresPrivateBridgeGrant(spec, scope, grant, PostgresReplicationBridgeCreate, grant.AdmittedAt, false) {
		return PostgresReplicationCreatedPrivateBridge{}, invalidReplicationProbe()
	}
	bounded, cancel := context.WithTimeout(ctx, postgresPrivateBridgeObservationWindow)
	defer cancel()
	return observeCreatedPostgresPrivateBridge(bounded, taskRunner, spec, grant, id, name, scope)
}

func observeCreatedPostgresPrivateBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	grant PostgresReplicationPrivateBridgeGrant,
	id, name string,
	scope workexecution.Input,
) (PostgresReplicationCreatedPrivateBridge, error) {
	var zero PostgresReplicationCreatedPrivateBridge
	view, digest, topology, err := inspectEmptyPostgresPrivateBridgeTopology(ctx, taskRunner, spec, name, id)
	if err != nil {
		return zero, err
	}
	if !view.Created.After(grant.AdmittedAt) || !view.Created.Before(grant.ExpiresAt) ||
		digest != grant.Preflight.ServingNetworksSHA256 || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	return PostgresReplicationCreatedPrivateBridge{Scope: scope, CreateRevision: grant.Revision, NetworkID: id,
		CreatedAt: view.Created.UTC(), ObservedAt: time.Now().UTC(), ServingNetworksSHA256: digest, ServingTopologySHA256: topology}, nil
}

func requireListedPostgresPrivateBridge(ctx context.Context, taskRunner runner.Runner, name, expectedID string) error {
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"network",
			"ls",
			"--no-trunc",
			"--filter",
			"name=^" + name + "$",
			"--format",
			"{{.ID}} {{.Name}}",
		}, CaptureLimitBytes: 4096})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	fields := strings.Fields(string(result.Stdout))
	if expectedID == "" && len(fields) == 0 ||
		expectedID != "" && len(fields) == 2 && fields[0] == expectedID && fields[1] == name {
		return nil
	}
	return invalidReplicationProbe()
}

func readOwnedPostgresPrivateBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	name, id string,
) (postgresPrivateBridgeDockerView, error) {
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", "{{json .}}", id}})
	if err != nil {
		return postgresPrivateBridgeDockerView{}, err
	}
	defer clear(result.Stdout)
	return matchOwnedPostgresPrivateBridge(result.Stdout, spec, id, name, time.Now())
}

func inspectEmptyPostgresPrivateBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	name, id string,
) (postgresPrivateBridgeDockerView, string, error) {
	view, exact, _, err := inspectEmptyPostgresPrivateBridgeTopology(ctx, taskRunner, spec, name, id)
	return view, exact, err
}

func inspectEmptyPostgresPrivateBridgeTopology(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	name, id string,
) (postgresPrivateBridgeDockerView, string, string, error) {
	var zero postgresPrivateBridgeDockerView
	if err := requireListedPostgresPrivateBridge(ctx, taskRunner, name, id); err != nil {
		return zero, "", "", err
	}
	before, err := readOwnedPostgresPrivateBridge(ctx, taskRunner, spec, name, id)
	if err != nil || len(before.Containers) != 0 {
		return zero, "", "", invalidReplicationProbe()
	}
	digest, topology, sourceName, err := inspectPostgresPrivateBridgeTopology(ctx, taskRunner, spec, name, id, "")
	if err != nil {
		return zero, "", "", err
	}
	if err := inspectPrivateReplicationBridgeConsumers(ctx, taskRunner, PostgresReplicationStandbyInput{Scope: spec.Scope, NetworkID: id}, name, strings.TrimPrefix(sourceName, "/"), nil); err != nil {
		return zero, "", "", err
	}
	after, err := readOwnedPostgresPrivateBridge(ctx, taskRunner, spec, name, id)
	if err != nil || len(after.Containers) != 0 || !after.Created.Equal(before.Created) {
		return zero, "", "", invalidReplicationProbe()
	}
	finalDigest, finalSource, err := inspectPostgresPrivateBridgeSource(ctx, taskRunner, spec, name, id, "")
	if err != nil || finalDigest != digest || finalSource != sourceName {
		return zero, "", "", invalidReplicationProbe()
	}
	return after, digest, topology, nil
}

func samePostgresPrivateBridgePreflight(
	observed PostgresReplicationPrivateBridgePreflight,
	grant PostgresReplicationPrivateBridgeGrant,
) bool {
	if observed.ObservedAt.Before(grant.AdmittedAt) || !observed.ObservedAt.Before(grant.ExpiresAt) {
		return false
	}
	observed.ObservedAt = grant.Preflight.ObservedAt
	return observed == grant.Preflight
}
