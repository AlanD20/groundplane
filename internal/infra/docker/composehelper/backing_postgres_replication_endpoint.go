package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// VerifyPostgresReplicationEndpointCandidate reopens the exact activated
// runtime before a route is changed and during read-only reconciliation. It
// checks the original isolation and the installed data without modifying either.
func VerifyPostgresReplicationEndpointCandidate(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateInput,
	start executionplan.PostgresReplicationServingStartGrant,
	running executionplan.PostgresReplicationServingStarted,
	enabled backingchange.Receipt,
) error {
	_, err := observePostgresReplicationEndpointCandidate(ctx, commands, input, start, running, enabled, false, nil)
	return err
}

func ObservePostgresReplicationDirectEndpoint(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateInput,
	start executionplan.PostgresReplicationServingStartGrant,
	running executionplan.PostgresReplicationServingStarted,
	enabled backingchange.Receipt,
) (executionplan.PostgresReplicationDirectEndpointObservation, error) {
	var zero executionplan.PostgresReplicationDirectEndpointObservation
	plan := input.Private.Fence.Probe.Standby.Scope.Plan
	if plan.Mode != backingchange.Direct || input.Managed != nil {
		return zero, invalidReplicationProbe()
	}
	observed, err := observePostgresReplicationEndpointCandidate(
		ctx,
		commands,
		input,
		start,
		running,
		enabled,
		false,
		nil,
	)
	if err != nil {
		return zero, err
	}
	result := executionplan.PostgresReplicationDirectEndpointObservation{
		StableAlias: backingendpoint.New(plan.Service),
		Serving:     observed.endpoint,
	}
	if err := result.Validate(plan, running); err != nil {
		return zero, err
	}
	return result, nil
}

// ObservePostgresReplicationServingHealth verifies the activated candidate's
// PostgreSQL process and address without changing its runtime. The caller
// independently verifies the stable proxy route and consumer access.
func ObservePostgresReplicationServingHealth(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateInput,
	start executionplan.PostgresReplicationServingStartGrant,
	running executionplan.PostgresReplicationServingStarted,
	enabled backingchange.Receipt,
) (executionplan.PostgresServingObservation, error) {
	observed, err := observePostgresReplicationEndpointCandidate(
		ctx,
		commands,
		input,
		start,
		running,
		enabled,
		true,
		nil,
	)
	if err != nil {
		return executionplan.PostgresServingObservation{}, err
	}
	return observed.health, nil
}

type postgresReplicationEndpointReadback struct {
	endpoint executionplan.PostgresReplicationServingStarted
	health   executionplan.PostgresServingObservation
}

func observePostgresReplicationEndpointCandidate(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateInput,
	start executionplan.PostgresReplicationServingStartGrant,
	running executionplan.PostgresReplicationServingStarted,
	enabled backingchange.Receipt,
	verifyHealth bool,
	retirement *postgresReplicationRetiredSource,
) (_ postgresReplicationEndpointReadback, resultErr error) {
	var zero postgresReplicationEndpointReadback
	fence := input.Private.Fence
	standby := fence.Probe.Standby
	pair, err := fence.Probe.open(backingchange.EnableCandidate)
	isolation, isolationErr := input.Private.Isolation.Reference()
	proof, proofErr := running.Reference(start, input.TransferGrant.Shutdown)
	storageProof, storageErr := input.Transferred.Reference(input.TransferGrant)
	candidate := start.Created.Candidate
	generation, genErr := candidate.Generation()
	intent := input.Private.Intent
	if ctx == nil || commands == nil || input.Storage.SeedExecutor == nil || fence.ConfirmClaim == nil ||
		err != nil || isolationErr != nil || proofErr != nil || storageErr != nil || genErr != nil ||
		pair.Plan.Operation != backingchange.ChangeRuntime || !input.TransferGrant.Replay || !start.Replay ||
		input.TransferGrant.ShutdownGrant.Promotion.Intent != intent || intent.Validate() != nil ||
		intent.Standby != fence.Probe.Verified || *pair.Cutover.Pending != intent.Effect || fence.Intent != input.Private.Isolation.Intent ||
		isolation != intent.IsolationEvidence || len(pair.Cutover.Receipts) != 3 || pair.Cutover.Receipts[1].Proof != isolation ||
		pair.Cutover.Receipts[1].Effect != fence.Intent.Effect || fence.Intent.Validate(intent.Standby) != nil ||
		start.Created.StorageEvidence != storageProof || start.Effect != intent.Effect || enabled.Effect != intent.Effect ||
		enabled.Observed != generation || enabled.Proof != proof {
		return zero, invalidReplicationProbe()
	}
	deadline := standby.Scope.Attempt.Deadline
	if limit := time.Now().Add(40 * time.Second); retirement != nil || limit.Before(deadline) {
		deadline = limit
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	local := postgresRollbackAgentRunner{Runner: commands}
	target, err := postgresReplicationServingVolume(standby.Scope.VolumeRoot, pair)
	if err != nil {
		return zero, err
	}
	spec, files, err := openPostgresReplicationServingRuntime(input, pair, target)
	if err != nil || candidate.ArtifactID != spec.artifact.GetArtifactId() || candidate.LocalImageID != spec.image ||
		candidate.DataDockerName != spec.data.GetDockerName() {
		return zero, invalidReplicationProbe()
	}
	stopped, err := inspectPrivatePostgresStandby(ctx, local, standby)
	shutdown := input.TransferGrant.Shutdown
	if err != nil || !stopped.cleanlyExited() || !stopped.StartedAt.Equal(shutdown.StartedAt) ||
		!stopped.FinishedAt.Equal(shutdown.FinishedAt) {
		return zero, invalidReplicationProbe()
	}
	executor, err := backingfence.New(target.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	attest := func() error {
		if retirement == nil {
			if err := attestPostgresReplicationServingInputs(ctx, local, input, pair, target, spec, files, stopped, executor, true); err != nil {
				return err
			}
		} else {
			// The committed transfer pins the adopted inode. Reopen its
			// serving mount directly, including on read-only replay after the
			// original seed execution deadline.
			if candidate.DataDevice != input.Transferred.Data.Device || candidate.DataInode != input.Transferred.Data.Inode {
				return invalidReplicationProbe()
			}
			if err := verifyDormantPostgresInode(target.AuthorizedVolumeDir, spec.data.GetComposeName(), managedPostgresStartStorage(candidate)); err != nil {
				return err
			}
			if err := verifyDormantPostgresManagedVolume(ctx, local, spec); err != nil {
				return err
			}
			if err := attestPostgresReplicationServingConfiguration(ctx, local, fence.Intent.Binding.Serving.NetworkID, target, spec, files); err != nil {
				return err
			}
			latest, err := inspectPrivatePostgresStandby(ctx, local, standby)
			if err != nil || latest != stopped || !latest.CreatedAt.Equal(fence.Probe.Verified.Created.CreatedAt) {
				return invalidReplicationProbe()
			}
			if tls := retirement.recoveryTLS; tls != nil {
				// A replacement Agent has the sealed TLS proof, not the
				// original worker's in-memory access files.
				create := input.Storage.CreateGrant
				if create.Preflight.Placement != fence.Probe.Verified.Created.Placement || tls.Validate() != nil {
					return invalidReplicationProbe()
				}
				source := standby
				source.ProtectedAccess = create.Preflight.SourceReceiptEvidence
				source.ProtectedAccessRevision = create.Preflight.SourceReceiptRevision
				custody := PostgresReplicationStandbyInterruptionInput{
					Bridge: PostgresReplicationPrivateBridge{Standby: source}, Storage: input.Storage, TLS: *tls, Create: create,
				}
				access, err := checkInterruptedPostgresPrivateMountCustody(ctx, local, custody, latest, true, true)
				if err != nil || !access {
					return invalidReplicationProbe()
				}
			} else if err := input.Storage.confirmVolumeConsumers(ctx, local, standby, fence.Probe.Verified.Created.Placement, stopped.ContainerID, "exited"); err != nil {
				return err
			}
			if err := retirement.confirm(ctx, local, input, pair, executor.Inspect); err != nil {
				return err
			}
		}
		if err := confirmPostgresReplicationVolumeConsumers(ctx, local, candidate.DataDockerName, "", candidate.ContainerID, "running"); err != nil {
			return err
		}
		if input.Managed != nil {
			return verifyManagedReplicationServingMembers(
				ctx,
				local,
				running.NetworkID,
				[]string{input.Managed.Proxy.ContainerID, candidate.ContainerID},
			)
		}
		return verifyDirectReplicationAlias(
			ctx,
			local,
			backingendpoint.New(pair.Plan.Service),
			running,
			candidate.ContainerID,
			pair.Source.Target.ContainerID,
		)
	}
	read := func(ctx context.Context) (StartedPostgresRestore, error) {
		if retirement != nil {
			return inspectPostgresReplicationServingStartedWithPolicy(
				ctx,
				local,
				spec,
				input.Managed,
				fence.Intent.Binding.Serving,
				start,
				&retirement.policy,
			)
		}
		return inspectPostgresReplicationServingStarted(
			ctx,
			local,
			spec,
			input.Managed,
			fence.Intent.Binding.Serving,
			start,
		)
	}
	if err := attest(); err != nil {
		return zero, err
	}
	observed, identity, err := verifyPostgresReplicationPrimary(
		ctx,
		local,
		candidate.ContainerID,
		running.Identity,
		read,
	)
	if err != nil {
		return zero, err
	}
	if !matchesActivatedPostgresReplicationEndpoint(observed, running) {
		return zero, invalidReplicationProbe()
	}
	var health executionplan.PostgresServingObservation
	if verifyHealth {
		probe, err := probeServingPostgresRestore(ctx, local, observed)
		if err != nil {
			return zero, err
		}
		health = executionplan.PostgresServingObservation{Candidate: observed, ServerVersion: probe.ServerVersion,
			PostmasterStartedAt: probe.PostmasterStartedAt}
	}
	if err := attest(); err != nil {
		return zero, err
	}
	if latest, err := read(ctx); err != nil || latest != observed {
		return zero, invalidReplicationProbe()
	}
	if err := fence.ConfirmClaim(ctx, standby.Scope.Attempt); err != nil {
		return zero, err
	}
	running.Identity, running.ObservedAt = identity, time.Now().UTC()
	if verifyHealth {
		health.ObservedAt = running.ObservedAt
		if err := health.Validate(); err != nil {
			return zero, err
		}
	}
	return postgresReplicationEndpointReadback{endpoint: running, health: health}, nil
}
