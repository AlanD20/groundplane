package composehelper

import (
	"context"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ObserveInterruptedDirectPostgresStart reads the exact first candidate boot.
// The original must still be cleanly stopped with its restart policy disabled.
func ObserveInterruptedDirectPostgresStart(ctx context.Context, taskRunner runner.Runner,
	input PostgresConsumedEnableInspectionInput, admittedAt, originalDeadline time.Time,
) (_ executionplan.StartedBackingPostgresCandidate, _ time.Time, resultErr error) {
	var zero executionplan.StartedBackingPostgresCandidate
	if ctx == nil || taskRunner == nil || input.Plan.Operation != backingchange.ReplaceWithDatabase ||
		input.Plan.Mode != backingchange.Direct || admittedAt.IsZero() || !originalDeadline.After(admittedAt) {
		return zero, time.Time{}, postgresRestoreStartUncertain()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, time.Time{}, postgresRestoreStartUncertain()
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	prior, err := executionplan.OpenBackingInstancePredecessor(
		input.PriorRuntime,
		input.Plan,
		input.HostID,
		input.VolumeRoot,
	)
	if err != nil {
		return zero, time.Time{}, err
	}
	_, spec, err := openPostgresConsumedEnable(input, prior)
	if err != nil {
		return zero, time.Time{}, err
	}
	engine, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return zero, time.Time{}, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	taskRunner = postgresRollbackAgentRunner{Runner: taskRunner}
	checkOriginal := postgresConsumedEnablePriorCheck(engine, input.VolumeRoot, prior.Target, input.Original)
	if err := checkOriginal(ctx); err != nil {
		return zero, time.Time{}, err
	}
	first, err := observeStartedPostgres(ctx, taskRunner, spec, input.Candidate)
	if err != nil {
		return zero, time.Time{}, err
	}
	if first.StartedAt.Before(admittedAt) || !first.StartedAt.Before(originalDeadline) ||
		!first.StartedAt.After(input.Original.FinishedAt) {
		return zero, time.Time{}, postgresRestoreStartUncertain()
	}
	if err := confirmInterruptedDirectPostgresStart(ctx, taskRunner, engine, prior, spec, first); err != nil {
		return zero, time.Time{}, err
	}
	last, err := observeStartedPostgres(ctx, taskRunner, spec, input.Candidate)
	if err != nil {
		return zero, time.Time{}, err
	}
	if err := checkOriginal(ctx); err != nil {
		return zero, time.Time{}, err
	}
	observedAt := time.Now().UTC()
	if first != last || observedAt.Before(last.StartedAt) || ctx.Err() != nil {
		return zero, time.Time{}, postgresRestoreStartUncertain()
	}
	return last, observedAt, nil
}

func confirmInterruptedDirectPostgresStart(ctx context.Context, taskRunner runner.Runner, engine *backingfence.Executor,
	prior backingchange.DirectPredecessor, spec dormantPostgresSpec, started StartedPostgresRestore,
) error {
	candidate, err := postgresRollbackCandidateFenceTarget(spec, started)
	if err != nil {
		return err
	}
	address, err := netip.ParseAddr(started.Address)
	if err != nil {
		return postgresRestoreStartUncertain()
	}
	accepted := backingfence.DirectStartedCandidate{StartedAt: started.StartedAt, NetworkID: started.NetworkID,
		EndpointID: started.EndpointID, Address: address, DormantCandidate: backingfence.DormantCandidate{
			ContainerID: candidate.ContainerID, ImageID: candidate.ImageID, ComposeName: candidate.ComposeName,
			AppliedPlanID: candidate.AppliedPlanID, RenderGeneration: candidate.RenderGeneration,
			ConfigSHA256: started.Prepared.ConfigSHA256,
			Volume:       backingfence.AbsenceVolume{ID: candidate.DataVolumeID, Key: candidate.DataVolumeKey},
		}}
	if err := engine.RequirePostgresRollbackMembers(ctx, prior.Target, candidate); err != nil {
		return err
	}
	if _, err := engine.InspectPostgresRollbackCandidate(ctx, candidate, accepted, prior.ConsumerNetworkID, false); err != nil {
		return err
	}
	return inspectPostgresConsumedEnableNetwork(ctx, taskRunner, spec, prior.Target.ContainerID)
}
