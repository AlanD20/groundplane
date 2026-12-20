package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

// ApplyManagedPostgresRollbackStartTakeover starts the retained container once
// after a fresh Controller commit under the replacement lease. It keeps both
// runtime identities and the old Envoy route pinned across admission. A
// separately authorized observer accounts for the consumed Start.
func ApplyManagedPostgresRollbackStartTakeover(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	artifact []byte,
	anchorRevision int64,
	anchorAt time.Time,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	authorize ManagedPostgresRollbackOriginalSwitchDispatch,
) error {
	if ctx == nil || commands == nil || authorize == nil || ctx.Err() != nil {
		return invalidManagedPostgresRollbackOriginalStart()
	}
	now := time.Now()
	if recovery.AdmittedAt.After(now) || !now.Before(recovery.ExpiresAt) {
		return invalidManagedPostgresRollbackOriginalStart()
	}
	scope := executionplan.ManagedPostgresRollbackStartTakeoverScope{
		Recovery:       recovery,
		AnchorRevision: anchorRevision,
		AnchorAt:       anchorAt,
	}
	effect, err := executionplan.ManagedPostgresRollbackEnableEffect(input.Assignment)
	if err != nil {
		return err
	}
	if err := executionplan.ValidateManagedPostgresRollbackStartTakeover(input.Attempt, input.Assignment, effect, scope); err != nil {
		return err
	}
	spec, err := openManagedPostgresRollbackStartArtifact(input, artifact)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	_, err = withManagedPostgresRollbackOriginalStart(
		ctx,
		commands,
		input,
		spec,
		recovery.ExpiresAt,
		func(effects managedPostgresRollbackOriginalStartEffects) (ManagedPostgresRollbackOriginalStartReadback, error) {
			return ManagedPostgresRollbackOriginalStartReadback{}, applyManagedPostgresRollbackStartTakeover(
				ctx,
				input,
				recovery,
				authorize,
				effects,
			)
		},
	)
	return err
}

func applyManagedPostgresRollbackStartTakeover(
	ctx context.Context,
	input ManagedPostgresRollbackFenceInput,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	authorize ManagedPostgresRollbackOriginalSwitchDispatch,
	effects managedPostgresRollbackOriginalStartEffects,
) error {
	before, err := effects.stopped(ctx)
	if err != nil {
		return err
	}
	saved, verified, fenced := input.Assignment, input.Assignment.OriginalVerified, input.Assignment.Fenced
	expected := PostgresRollbackFencedPair{
		Original:      managedPostgresRollbackFenceObservation(fenced.Original),
		OriginalData:  fenced.Original.Storage,
		Candidate:     managedPostgresRollbackFenceObservation(fenced.Candidate),
		CandidateData: fenced.Candidate.Storage,
	}
	if !samePostgresRollbackFencedPair(expected, before.PostgresRollbackFencedPair) ||
		before.FenceRevision != saved.FenceRevision || before.FenceProof != saved.FenceProof || before.Route != verified.Route ||
		!before.Route.Converged(saved.Current.Route.Generation) || before.ConfigSHA256 != saved.Current.ConfigSHA256 ||
		before.OriginalImageID != verified.OriginalImageID || before.OriginalArtifactSHA256 != verified.OriginalArtifactSHA256 ||
		before.ObservedAt.Before(
			recovery.AdmittedAt,
		) || !before.ObservedAt.Before(recovery.ExpiresAt) || ctx.Err() != nil {
		return invalidManagedPostgresRollbackOriginalStart()
	}
	revision, fresh, err := authorize(ctx)
	if err != nil {
		return err
	}
	if !fresh || revision <= recovery.Revision || ctx.Err() != nil {
		return invalidManagedPostgresRollbackOriginalStart()
	}
	after, err := effects.stopped(ctx)
	if err != nil {
		return err
	}
	expectedAfter := before
	expectedAfter.ObservedAt = after.ObservedAt
	if after != expectedAfter || after.ObservedAt.Before(before.ObservedAt) ||
		!after.ObservedAt.Before(recovery.ExpiresAt) || ctx.Err() != nil {
		return invalidManagedPostgresRollbackOriginalStart()
	}
	return effects.start(ctx)
}
