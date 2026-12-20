package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresInstallationObserveInput struct {
	Attempt         workexecution.Attempt
	Topology        backingchange.ManagedPostgresTopology
	PrimaryArtifact []byte
}

type ManagedPostgresInstallationObservation struct {
	Topology      backingchange.ManagedPostgresTopology
	EnvoyReadback []byte
	Proof         workexecution.Input
}

// ObserveManagedPostgresInstallation returns the exact evidence expected by
// the initial installation recorder. Call it with the authenticated current
// installation attempt and its selected primary artifact while the installer
// retains the native backing ownership claim. This check creates no runtime.
func ObserveManagedPostgresInstallation(ctx context.Context, volumeRoot string, taskRunner runner.Runner,
	authenticated workexecution.Identity, input ManagedPostgresInstallationObserveInput,
) (result ManagedPostgresInstallationObservation, resultErr error) {
	attempt, topology := input.Attempt, input.Topology
	now := time.Now().UTC()
	if ctx == nil || taskRunner == nil || attempt.Validate() != nil || authenticated != attempt.Executor ||
		authenticated.Executor != workexecution.Agent || authenticated.HostID != topology.HostID ||
		attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		now.Before(*attempt.StartedAt) || !now.Before(attempt.Deadline) || !topology.ObservedAt.IsZero() ||
		topology.Validate() != nil || topology.Primary.AppliedPlanID != attempt.Input.ID ||
		topology.Proxy.AppliedPlanID != attempt.Input.ID || topology.Primary.StartedAt.Before(*attempt.StartedAt) ||
		topology.Proxy.StartedAt.Before(*attempt.StartedAt) || topology.Primary.StartedAt.After(now) ||
		topology.Proxy.StartedAt.After(now) {
		return result, invalidManagedPostgresInstallationAttempt()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	primary, err := backingfence.New(volumeRoot)
	if err != nil {
		return result, err
	}
	defer func() {
		if err := primary.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
			clear(result.EnvoyReadback)
			result = ManagedPostgresInstallationObservation{}
		}
	}()
	proxy, err := backingproxy.New(taskRunner)
	if err != nil {
		return result, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
			clear(result.EnvoyReadback)
			result = ManagedPostgresInstallationObservation{}
		}
	}()
	primaryCommands := composehelper.PostgresAgentDockerRunner(taskRunner)
	attestPrimary := func() error {
		target := topology.Primary
		current, err := primary.Inspect(ctx, target)
		if err != nil {
			return err
		}
		if current.Status != backingfence.Running || current.RestartDisabled != (target.RestartPolicy.Name == "no") {
			return invalidManagedPostgresInstallationAttempt()
		}
		return composehelper.InspectManagedPostgresPrimary(
			ctx,
			primaryCommands,
			volumeRoot,
			topology,
			input.PrimaryArtifact,
		)
	}
	if err := attestPrimary(); err != nil {
		return result, err
	}
	readback, err := proxy.ObserveInstalledPostgresTopology(ctx, topology)
	if err != nil {
		return result, err
	}
	if err := attestPrimary(); err != nil {
		clear(readback)
		return result, err
	}
	topology.ObservedAt = time.Now().UTC()
	if ctx.Err() != nil || !topology.ObservedAt.Before(attempt.Deadline) {
		clear(readback)
		return result, invalidManagedPostgresInstallationAttempt()
	}
	proof, err := backingchange.CaptureManagedPostgresInstallationEvidence(topology, attempt.Input.ID, readback)
	if err != nil || proof == attempt.Input {
		clear(readback)
		return result, invalidManagedPostgresInstallationAttempt()
	}
	return ManagedPostgresInstallationObservation{Topology: topology, EnvoyReadback: readback, Proof: proof}, nil
}

func invalidManagedPostgresInstallationAttempt() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL installation requires the exact active Agent attempt and installed primary",
	)
}
