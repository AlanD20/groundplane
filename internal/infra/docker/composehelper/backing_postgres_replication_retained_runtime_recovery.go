package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func openInterruptedPostgresReplicationRetainedRuntime(
	input PostgresReplicationServingCreateRecoveryInput,
	creation executionplan.PostgresReplicationServingCreateGrant,
	start executionplan.PostgresReplicationServingStartGrant,
	active executionplan.PostgresReplicationServingStarted,
	basis executionplan.PostgresReplicationOriginalRetirementBasis,
) (PostgresReplicationServingCreateInput, backingchange.Receipt, error) {
	var zero PostgresReplicationServingCreateInput
	var noReceipt backingchange.Receipt
	promotion := input.Promotion
	plan := promotion.Fence.Fence.Probe.Standby.Scope.Plan
	enabled, err := active.Reference(start, input.TransferGrant.Shutdown)
	generation, generationErr := start.Created.Candidate.Generation()
	created, creationErr := start.Created.Reference(creation, input.Transferred, promotion.Intent.Standby)
	storage, storageErr := input.Transferred.Reference(input.TransferGrant)
	if err != nil || generationErr != nil || creationErr != nil || storageErr != nil ||
		basis.Validate() != nil || basis.Fence != promotion.Fence.Isolation ||
		basis.Serving.Candidate.Prepared != start.Created.Candidate ||
		!matchesActivatedPostgresReplicationEndpoint(basis.Serving.Candidate, active) ||
		!creation.Replay || !start.Replay || !input.TransferGrant.Replay || start.CreatedEvidence != created ||
		creation.Effect != promotion.Intent.Effect || start.Effect != creation.Effect ||
		creation.StorageRevision != input.StorageRevision || creation.StorageEvidence != storage {
		return zero, noReceipt, invalidReplicationProbe()
	}
	switch plan.Mode {
	case backingchange.Direct:
		if input.Managed != nil || input.ManagedInput != (workexecution.Input{}) {
			return zero, noReceipt, invalidReplicationProbe()
		}
	case backingchange.Managed:
		if input.Managed == nil {
			return zero, noReceipt, invalidReplicationProbe()
		}
	default:
		return zero, noReceipt, invalidReplicationProbe()
	}
	physical := PostgresReplicationServingCreateInput{
		Private: PostgresReplicationPrivatePromotion{Fence: promotion.Fence.Fence,
			Isolation: promotion.Fence.Isolation, Intent: promotion.Intent, Cutoff: promotion.Cutoff, ConfirmPromoted: promotion.ConfirmPromoted},
		Storage:         input.Storage,
		TransferGrant:   input.TransferGrant,
		Transferred:     input.Transferred,
		StorageRevision: input.StorageRevision,
		RuntimeInput:    input.RuntimeInput,
		Managed:         input.Managed,
		ManagedInput:    input.ManagedInput,
	}
	return physical, backingchange.Receipt{Effect: start.Effect, Observed: generation, Proof: enabled}, nil
}

func observeInterruptedPostgresReplicationRetiredHealth(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, physical PostgresReplicationServingCreateInput,
	start executionplan.PostgresReplicationServingStartGrant, active executionplan.PostgresReplicationServingStarted,
	enabled backingchange.Receipt, grant executionplan.PostgresReplicationOriginalRetirementGrant,
	retired executionplan.PostgresReplicationOriginalRetired, policy backingchange.RestartPolicy,
) (_ executionplan.PostgresServingObservation, resultErr error) {
	var zero executionplan.PostgresServingObservation
	checkRoute := func() error { return nil }
	if input.Managed != nil {
		plan := input.Promotion.Fence.Fence.Probe.Standby.Scope.Plan
		selected, err := interruptedPostgresReplicationManagedSelection(plan, input, start, active)
		if err != nil {
			return zero, err
		}
		proxy, err := backingproxy.New(commands)
		if err != nil {
			return zero, err
		}
		defer func() {
			if err := proxy.Close(); err != nil {
				resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
			}
		}()
		authority := *input.Managed
		local := postgresRollbackAgentRunner{Runner: commands}
		checkRoute = func() error {
			route, err := inspectInterruptedPostgresReplicationManagedRoute(ctx, local, proxy, authority, selected)
			if err != nil {
				return err
			}
			if !route.Converged(authority.Transition.After.Generation) {
				return invalidReplicationProbe()
			}
			return nil
		}
	}
	if err := checkRoute(); err != nil {
		return zero, err
	}
	retirement := postgresReplicationRetiredSource{
		recoveryTLS: &input.TLS,
		grant:       grant,
		observed:    retired,
		policy:      policy,
	}
	observed, err := observePostgresReplicationEndpointCandidate(
		ctx,
		commands,
		physical,
		start,
		active,
		enabled,
		true,
		&retirement,
	)
	if err != nil {
		return zero, err
	}
	if err := verifyInterruptedPostgresReplicationRetirementHealth(observed.health, grant.Basis.Serving, retired.FinishedAt); err != nil {
		return zero, err
	}
	if err := checkRoute(); err != nil {
		return zero, err
	}
	return observed.health, nil
}
