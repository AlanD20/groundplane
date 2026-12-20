package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresProvisionReadback struct {
	Attempt      workexecution.Attempt
	Wire         []byte
	HeadRevision int64
	Prepared     composehelper.ManagedPostgresDormantPreparation
	Primary      composehelper.ManagedPostgresProvisionStarted
	Proxy        composehelper.ManagedPostgresProvisionStarted
}

// VerifyManagedPostgresProvisionedRuntime reopens the authenticated initial
// assignment and returns its installed topology and Envoy convergence proof.
// Reopen the exact process generations acknowledged by the two start stages.
// Call while holding the same native Work claims.
func VerifyManagedPostgresProvisionedRuntime(ctx context.Context, volumeRoot string, taskRunner runner.Runner,
	authenticated workexecution.Identity, input ManagedPostgresProvisionReadback,
) (result ManagedPostgresInstallationObservation, resultErr error) {
	if ctx == nil || taskRunner == nil {
		return result, invalidManagedPostgresInstallationAttempt()
	}
	plan, err := backingprovision.OpenManagedPostgresProvision(input.Attempt, authenticated, input.Wire)
	if err != nil {
		return result, err
	}
	now := time.Now().UTC()
	if plan.VolumeRoot != volumeRoot || now.Before(*input.Attempt.StartedAt) || !now.Before(input.Attempt.Deadline) ||
		!validManagedProvisionReadback(input, now) {
		return result, invalidManagedPostgresInstallationAttempt()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	executor, err := backingproxy.New(taskRunner)
	if err != nil {
		return result, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
			clear(result.EnvoyReadback)
			result = ManagedPostgresInstallationObservation{}
		}
	}()
	runtime := backingproxy.ProvisionedPostgresRuntime{OwnerHeadRevision: input.HeadRevision,
		PrimaryContainer: input.Prepared.PrimaryContainer, ProxyContainer: input.Prepared.ProxyContainer,
		ConsumerNetwork: input.Prepared.ConsumerNetwork, UpstreamNetwork: input.Prepared.UpstreamNetwork, PrimaryStorage: input.Prepared.PrimaryStorage}
	before, err := executor.ReadProvisionedPostgresTopology(ctx, plan, runtime, *input.Attempt.StartedAt)
	if err != nil {
		return result, err
	}
	if err := plan.VerifyInstalledTopology(before); err != nil {
		return result, err
	}
	if !before.Primary.StartedAt.Equal(input.Primary.StartedAt) ||
		!before.Proxy.StartedAt.Equal(input.Proxy.StartedAt) {
		return result, invalidManagedPostgresInstallationAttempt()
	}
	observed, err := ObserveManagedPostgresInstallation(
		ctx,
		volumeRoot,
		taskRunner,
		authenticated,
		ManagedPostgresInstallationObserveInput{
			Attempt:         input.Attempt,
			Topology:        before,
			PrimaryArtifact: plan.Compose,
		},
	)
	if err != nil {
		return result, err
	}
	after, err := executor.ReadProvisionedPostgresTopology(ctx, plan, runtime, *input.Attempt.StartedAt)
	if err != nil || after != before || ctx.Err() != nil {
		clear(observed.EnvoyReadback)
		if err != nil {
			return result, err
		}
		return result, invalidManagedPostgresInstallationAttempt()
	}
	after.ObservedAt = time.Now().UTC()
	if !after.ObservedAt.Before(input.Attempt.Deadline) {
		clear(observed.EnvoyReadback)
		return result, invalidManagedPostgresInstallationAttempt()
	}
	proof, err := backingchange.CaptureManagedPostgresInstallationEvidence(
		after,
		input.Attempt.Input.ID,
		observed.EnvoyReadback,
	)
	if err != nil || proof == input.Attempt.Input {
		clear(observed.EnvoyReadback)
		return result, invalidManagedPostgresInstallationAttempt()
	}
	return ManagedPostgresInstallationObservation{
		Topology:      after,
		EnvoyReadback: observed.EnvoyReadback,
		Proof:         proof,
	}, nil
}

func validManagedProvisionReadback(input ManagedPostgresProvisionReadback, now time.Time) bool {
	prepared, primary, proxy := input.Prepared, input.Primary, input.Proxy
	if input.HeadRevision <= 0 || prepared.Input != input.Attempt.Input || len(prepared.Effects) != 6 ||
		primary.Action != composehelper.ManagedPostgresStartPrimary || proxy.Action != composehelper.ManagedPostgresStartProxy ||
		primary.ContainerID != prepared.PrimaryContainer || proxy.ContainerID != prepared.ProxyContainer ||
		primary.Revision <= prepared.Effects[5].Revision || proxy.Revision <= primary.Revision || proxy.StartedAt.Before(primary.ObservedAt) {
		return false
	}
	for _, receipt := range []composehelper.ManagedPostgresProvisionStarted{primary, proxy} {
		if receipt.AttemptID != input.Attempt.ID || receipt.Input != input.Attempt.Input ||
			receipt.StartedAt.IsZero() ||
			receipt.StartedAt.Location() != time.UTC ||
			receipt.ObservedAt.Location() != time.UTC ||
			receipt.StartedAt.Before(prepared.ObservedAt) ||
			receipt.ObservedAt.Before(receipt.StartedAt) ||
			receipt.ObservedAt.After(now) {
			return false
		}
	}
	return true
}
