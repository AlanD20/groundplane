package backupruntime

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ContinueManagedPostgresReplicationSwitch completes only the reviewed
// transition under the replacement's committed lease. verifyActivation
// checks the activated candidate, fenced original and current local claim.
func ContinueManagedPostgresReplicationSwitch(
	ctx context.Context,
	commands runner.Runner,
	input ManagedEndpointSwitchInput,
	admission backingchange.ManagedEndpointAdmission,
	continuationRevision int64,
	expiry time.Time,
	verifyActivation func(context.Context) error,
) (_ backingchange.ManagedEndpointSwitchReport, resultErr error) {
	if ctx == nil || commands == nil || verifyActivation == nil {
		return backingchange.ManagedEndpointSwitchReport{}, invalidManagedEndpointSwitchInput()
	}
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return backingchange.ManagedEndpointSwitchReport{}, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return continueManagedPostgresReplicationSwitch(
		ctx,
		proxy,
		input,
		admission,
		continuationRevision,
		expiry,
		verifyActivation,
	)
}

func continueManagedPostgresReplicationSwitch(
	ctx context.Context,
	proxy managedEndpointExecutor,
	input ManagedEndpointSwitchInput,
	admission backingchange.ManagedEndpointAdmission,
	continuationRevision int64,
	expiry time.Time,
	verifyActivation func(context.Context) error,
) (backingchange.ManagedEndpointSwitchReport, error) {
	var zero backingchange.ManagedEndpointSwitchReport
	selected, err := openManagedEndpointTopology(input)
	now := time.Now().UTC()
	if err != nil || input.Plan.Operation != backingchange.ChangeRuntime || input.Plan.Mode != backingchange.Managed ||
		now.Before(input.Attempt.Deadline) || input.Candidate.StartedAt.After(now) || admission.AdmittedAt.After(now) ||
		admission.AdmittedAt.Location() != time.UTC || admission.AdmittedAt.Before(input.Candidate.StartedAt) ||
		!admission.Replay || admission.Authority != input.Reviewed || admission.AuthorityInput != input.AuthorityInput ||
		admission.Effect != *input.Progress.Pending || admission.GrantRevision != input.GrantRevision ||
		admission.Revision <= input.GrantRevision || continuationRevision < admission.Revision ||
		expiry.Location() != time.UTC || !now.Before(expiry) || expiry.After(now.Add(maximumManagedEndpointContinuation)) {
		return zero, invalidManagedEndpointSwitchInput()
	}
	ctx, cancel := context.WithDeadline(ctx, expiry)
	defer cancel()
	if err := verifyActivation(ctx); err != nil {
		return zero, err
	}
	transition := input.Reviewed.Transition
	_, err = proxy.Switch(ctx, selected, transition, func(
		actionCtx context.Context, actual backingproxy.Selection, actualTransition backingendpoint.ManagedTransition,
	) error {
		if actual != selected || actualTransition != transition || actionCtx.Err() != nil {
			return invalidManagedEndpointSwitchInput()
		}
		if err := verifyActivation(actionCtx); err != nil {
			return err
		}
		return actionCtx.Err()
	})
	if err != nil {
		return zero, err
	}
	if err := verifyActivation(ctx); err != nil {
		return zero, err
	}
	receipt, err := proxy.ReconcileSwitch(ctx, selected, transition)
	if err != nil {
		return zero, err
	}
	sealed, err := transition.Seal()
	if err != nil {
		return zero, err
	}
	digest := sealed.AfterDigest()
	observedAt := time.Now().UTC()
	if ctx.Err() != nil || !observedAt.Before(expiry) || receipt.ContainerID != selected.Proxy.ContainerID ||
		!receipt.StartedAt.Equal(
			selected.Proxy.StartedAt,
		) || !receipt.Observation.Converged(transition.After.Generation) ||
		receipt.ConfigSHA256 != hex.EncodeToString(digest[:]) {
		return zero, invalidManagedEndpointSwitchInput()
	}
	return backingchange.ManagedEndpointSwitchReport{
		GrantRevision: input.GrantRevision, DispatchRevision: admission.Revision, Authority: input.AuthorityInput,
		Original: input.Reviewed.Original, Candidate: input.Progress.Pending.Target, Proxy: input.Reviewed.Proxy,
		Observation: receipt.Observation, ConfigSHA256: receipt.ConfigSHA256, ObservedAt: observedAt,
	}, nil
}
