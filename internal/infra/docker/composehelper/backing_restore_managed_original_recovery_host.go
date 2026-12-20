package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
)

type managedPostgresRecoveryOriginalHost struct {
	input          ManagedPostgresRecoveryOriginalInput
	previousExitAt time.Time
	spec           dormantPostgresSpec
	topology       backingchange.ManagedPostgresTopology
	commands       runner.Runner
	fence          *backingfence.Executor
	proxy          *backingproxy.Executor
	observer       postgresRollbackObserver
	socket         *postgres16protocol.SocketVolume
}

func openManagedPostgresRecoveryOriginalSocket(
	topology backingchange.ManagedPostgresTopology,
	primaryArtifact []byte,
) (*postgres16protocol.SocketVolume, error) {
	if len(primaryArtifact) == 0 || len(primaryArtifact) > executionplan.MaximumPlanBytes {
		return nil, invalidManagedPostgresRecoveryOriginal()
	}
	digest := sha256.Sum256(primaryArtifact)
	if hex.EncodeToString(digest[:]) != topology.PrimaryArtifactSHA256 {
		return nil, invalidManagedPostgresRecoveryOriginal()
	}
	artifact, err := executionplan.OpenNativePredecessorArtifact(topology.Primary.EnvironmentID, primaryArtifact)
	if err != nil {
		return nil, err
	}
	if artifact.GetArtifactId() != topology.PrimaryArtifactID ||
		executionplan.ValidateCapturedArtifact(
			topology.Primary.AppliedPlanID,
			topology.Primary.RenderGeneration,
			artifact,
		) != nil {
		return nil, invalidManagedPostgresRecoveryOriginal()
	}
	for _, service := range artifact.GetServices() {
		if service.GetServiceId() == topology.Primary.ServiceID &&
			service.GetComposeName() == topology.Primary.ComposeName &&
			service.GetPostgresToolsImage() != "" &&
			service.GetHasHealthcheck() {
			socket, err := postgres16protocol.SelectSocketVolume(artifact, service)
			if err != nil {
				return nil, err
			}
			if socket != nil {
				return socket, nil
			}
		}
	}
	return nil, invalidManagedPostgresRecoveryOriginal()
}

func (host managedPostgresRecoveryOriginalHost) stopped(ctx context.Context) error {
	original := host.topology
	state, err := host.fence.Inspect(ctx, original.Primary)
	if err != nil {
		return err
	}
	if !sameManagedPostgresCleanupFence(state, host.input.Retirement.OriginalFence) {
		return invalidManagedPostgresRecoveryOriginal()
	}
	if err := host.attestPrimaryArtifact(ctx, original); err != nil {
		return err
	}
	if err := host.attestCandidateAbsence(ctx); err != nil {
		return err
	}
	if err := verifyManagedPostgresStartProxy(ctx, host.proxy, host.input.Retirement.Bound.Plan,
		*host.input.Retirement.Bound.ManagedEndpoint, original); err != nil {
		return err
	}
	if err := verifyManagedPostgresStartBridge(ctx, host.commands, host.spec.network, original, nil); err != nil {
		return err
	}
	actual, err := readManagedPostgresStartedContainer(ctx, host.commands, original.Primary.ContainerID)
	if err != nil {
		return err
	}
	if _, ok := host.selectedPrivateEndpoint(actual, false); !ok {
		return invalidManagedPostgresRecoveryOriginal()
	}
	after, err := host.fence.Inspect(ctx, original.Primary)
	if err != nil {
		return err
	}
	if !sameManagedPostgresCleanupFence(after, state) {
		return invalidManagedPostgresRecoveryOriginal()
	}
	return ctx.Err()
}

func (host managedPostgresRecoveryOriginalHost) start(ctx context.Context) error {
	id := host.topology.Primary.ContainerID
	result, err := runEntryCommand(ctx, host.commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "start", id}})
	defer clear(result.Stdout)
	if err != nil {
		return postgresRestoreCommandError(err, "Docker could not start the exact retained Managed PostgreSQL primary")
	}
	if strings.TrimSpace(string(result.Stdout)) != id {
		return invalidManagedPostgresRecoveryOriginal()
	}
	return nil
}

func (host managedPostgresRecoveryOriginalHost) running(
	ctx context.Context,
	grant ManagedPostgresRecoveryOriginalGrant,
) (
	ManagedPostgresRecoveryOriginalReadback, error,
) {
	var zero ManagedPostgresRecoveryOriginalReadback
	first, _, err := host.inspectRunning(ctx, grant)
	if err != nil {
		return zero, err
	}
	started := StartedPostgresRestore{
		Prepared:  executionplan.DormantBackingCandidate{ContainerID: first.Primary.ContainerID},
		StartedAt: first.Primary.StartedAt,
		Address:   first.Route.Upstream.String(),
	}
	proof, err := verifyManagedPostgresHealthyCandidate(
		ctx,
		host.commands,
		started,
		func(ctx context.Context) (string, error) {
			current, status, err := host.inspectRunning(ctx, grant)
			if err != nil {
				return "", err
			}
			if current != first {
				return "", invalidManagedPostgresRecoveryOriginal()
			}
			return status, nil
		},
	)
	if err != nil {
		return zero, err
	}
	if proof.PostmasterStartedAt.Before(first.Primary.StartedAt.Truncate(time.Microsecond)) {
		return zero, invalidManagedPostgresRecoveryOriginal()
	}
	if err := host.attestCandidateAbsence(ctx); err != nil {
		return zero, err
	}
	raw, err := host.proxy.ObserveInstalledPostgresTopology(ctx, first)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	last, health, err := host.inspectRunning(ctx, grant)
	if err != nil {
		return zero, err
	}
	if first != last || health != "healthy" {
		return zero, invalidManagedPostgresRecoveryOriginal()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	last.ObservedAt = time.Now().UTC()
	evidence, err := backingchange.CaptureManagedPostgresInstallationEvidence(
		last,
		host.input.Retirement.Forward.Input.ID,
		raw,
	)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresRecoveryOriginalReadback{
		RetiredRevision:     host.input.RetiredRevision,
		StartRevision:       grant.Revision,
		Topology:            last,
		Evidence:            evidence,
		ServerVersion:       proof.ServerVersion,
		PostmasterStartedAt: proof.PostmasterStartedAt,
	}, nil
}

func (host managedPostgresRecoveryOriginalHost) inspectRunning(
	ctx context.Context,
	grant ManagedPostgresRecoveryOriginalGrant,
) (
	backingchange.ManagedPostgresTopology, string, error,
) {
	var zero backingchange.ManagedPostgresTopology
	original := host.topology
	actual, err := readManagedPostgresStartedContainer(ctx, host.commands, original.Primary.ContainerID)
	if err != nil {
		return zero, "", err
	}
	endpoint, ok := host.selectedPrivateEndpoint(actual, true)
	state := actual.State
	if !ok || state.Health == nil || state.StartedAt.Before(grant.AdmittedAt) ||
		!state.StartedAt.Before(
			grant.ExpiresAt,
		) || !state.StartedAt.After(host.input.Retirement.OriginalFence.FinishedAt) ||
		state.StartedAt.After(time.Now()) {
		return zero, "", invalidManagedPostgresRecoveryOriginal()
	}
	original.Primary.StartedAt = state.StartedAt.UTC()
	original.Primary.RestartPolicy = backingchange.RestartPolicy{Name: "no"}
	original.PrimaryEndpointID = endpoint.EndpointID
	original.ObservedAt = time.Time{}
	observed, err := host.fence.Inspect(ctx, original.Primary)
	if err != nil {
		return zero, "", err
	}
	if observed.ContainerID != original.Primary.ContainerID || observed.Status != backingfence.Running ||
		!observed.RestartDisabled || !observed.StartedAt.Equal(original.Primary.StartedAt) {
		return zero, "", invalidManagedPostgresRecoveryOriginal()
	}
	if err := host.attestPrimaryArtifact(ctx, original); err != nil {
		return zero, "", err
	}
	return original, state.Health.Status, nil
}

func (host managedPostgresRecoveryOriginalHost) attestPrimaryArtifact(
	ctx context.Context,
	topology backingchange.ManagedPostgresTopology,
) error {
	if err := InspectManagedPostgresPrimary(ctx, host.commands, host.input.Retirement.VolumeRoot, topology, host.input.PrimaryArtifact); err != nil {
		return err
	}
	return inspectPostgresRollbackServingSocket(ctx, host.commands, topology.Primary.ContainerID, host.socket)
}

func (host managedPostgresRecoveryOriginalHost) attestCandidateAbsence(ctx context.Context) error {
	scope, spec := host.input.Retirement, host.spec
	candidate := *scope.Bound.VerifiedPostgresCandidate
	state, err := postgresDormantRetirementDockerState(ctx, host.commands, spec, candidate.ContainerID, host.observer)
	if err != nil {
		return err
	}
	path := environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest{VolumeRoot: scope.VolumeRoot,
		VolumeDir: spec.artifact.AuthorizedVolumeDir, ComposeKey: spec.data.GetComposeName(), VolumeID: candidate.DataVolumeID}
	identity := environmentdirectoryhelper.AdoptedManagedVolumeIdentity{
		Device: candidate.DataDevice, Inode: candidate.DataInode, PriorComposeKey: host.topology.Primary.DataVolumeKey,
	}
	present, err := (environmentdirectoryhelper.Creator{}).InspectAdoptedManagedVolume(ctx, path, identity)
	if err != nil {
		return err
	}
	if state != (dormantPostgresRetirementState{}) || present {
		return invalidManagedPostgresRecoveryOriginal()
	}
	return ctx.Err()
}

func (host managedPostgresRecoveryOriginalHost) selectedPrivateEndpoint(
	actual managedPostgresStartedContainer,
	running bool,
) (*managedPostgresStartedEndpoint, bool) {
	target := host.topology.Primary
	network := host.topology.UpstreamNetwork.DockerID
	address := host.topology.Route.Upstream.String()
	state := actual.State
	endpoint := actual.Networks[host.spec.network]
	if actual.ID != target.ContainerID || actual.Image != target.ImageID || state == nil || state.Running != running ||
		state.Paused || state.Restarting || state.Dead || state.OOMKilled || state.ExitCode != 0 ||
		actual.Privileged || actual.PublishAllPorts || actual.RestartName != "no" || len(actual.Bindings) != 0 ||
		actual.Network != host.spec.network && actual.Network != network || len(actual.Networks) != 1 ||
		endpoint == nil || endpoint.IPAMConfig == nil || endpoint.IPAMConfig.IPv4Address != address ||
		endpoint.IPAMConfig.IPv6Address != "" || len(endpoint.IPAMConfig.LinkLocalIPs) != 0 || endpoint.GlobalIPv6Address != "" {
		return nil, false
	}
	for _, bindings := range actual.Ports {
		if len(bindings) != 0 {
			return nil, false
		}
	}
	if !running {
		return endpoint, state.Status == "exited" && state.PID == 0 && endpoint.EndpointID == "" &&
			endpoint.IPAddress == "" &&
			(endpoint.NetworkID == "" || endpoint.NetworkID == network) &&
			actual.SandboxID == "" &&
			actual.SandboxKey == ""
	}
	return endpoint, state.Status == "running" && state.PID > 0 &&
		host.recoveredPrimaryExitMatches(state.FinishedAt, state.StartedAt) &&
		endpoint.NetworkID == network &&
		validOwnedNetworkID(endpoint.EndpointID) &&
		endpoint.IPAddress == address &&
		validOwnedNetworkID(actual.SandboxID) &&
		actual.SandboxKey != ""
}

func (host managedPostgresRecoveryOriginalHost) recoveredPrimaryExitMatches(finished, started time.Time) bool {
	// Docker can retain the previous process's exit time after restarting a container.
	return finished.IsZero() || finished.Equal(host.previousExitAt) && finished.Before(started)
}
