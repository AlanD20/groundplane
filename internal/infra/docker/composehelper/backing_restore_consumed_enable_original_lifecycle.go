package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
)

type postgresConsumedEnableOriginalEffects struct {
	confirmFence         func(context.Context) error
	start                func(context.Context) error
	inspectStarted       func(context.Context, PostgresConsumedEnableOriginalGrant) (executionplan.PostgresRollbackStartedRuntime, error)
	probe                func(context.Context, executionplan.PostgresRollbackStartedRuntime) (string, time.Time, error)
	stableAlias          string
	networkName          string
	inspectPolicyRuntime func(context.Context, PostgresConsumedEnableOriginalGrant, bool) (executionplan.PostgresRollbackStartedRuntime, error)
	approvedPolicy       backingchange.RestartPolicy
}

func startPostgresConsumedEnableOriginal(ctx context.Context, input PostgresConsumedEnableOriginalInput,
	effects postgresConsumedEnableOriginalEffects, admit AdmitPostgresConsumedEnableOriginal,
) (PostgresConsumedEnableOriginalServing, error) {
	var zero PostgresConsumedEnableOriginalServing
	if err := effects.confirmFence(ctx); err != nil {
		return zero, err
	}
	preflight := PostgresConsumedEnableOriginalPreflight{RetiredRevision: input.RetiredRevision,
		Original: input.Retirement.Inspection.Original, CandidateAbsent: true, ObservedAt: time.Now().UTC()}
	grant, err := admit(ctx, preflight)
	if err != nil {
		return zero, err
	}
	if grant.Replay || !grant.Preflight.ObservedAt.Equal(preflight.ObservedAt) ||
		!validPostgresConsumedEnableOriginalGrant(ctx, input, grant) {
		return zero, invalidPostgresConsumedEnableOriginal()
	}
	dispatchCtx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	if err := effects.confirmFence(dispatchCtx); err != nil {
		return zero, err
	}
	if err := dispatchCtx.Err(); err != nil {
		return zero, err
	}
	// A lost ack may follow an accepted start. Independently inspect that
	// exact runtime instead of dispatching another Start.
	_ = effects.start(dispatchCtx)
	return finishPostgresConsumedEnableOriginal(ctx, input, grant, effects)
}

func finishPostgresConsumedEnableOriginal(ctx context.Context, input PostgresConsumedEnableOriginalInput,
	grant PostgresConsumedEnableOriginalGrant, effects postgresConsumedEnableOriginalEffects,
) (PostgresConsumedEnableOriginalServing, error) {
	var zero PostgresConsumedEnableOriginalServing
	expected := input.Retirement.Inspection.Original
	before, err := effects.inspectStarted(ctx, grant)
	if err != nil {
		return zero, err
	}
	if before.ContainerID != expected.ContainerID || before.Storage != expected.Data ||
		!before.StartedAt.After(grant.AdmittedAt) || !before.StartedAt.After(expected.FinishedAt) ||
		!workloadimage.LocalIDValid(
			before.LocalImageID,
		) || !workloadimage.LocalIDValid("sha256:"+before.ArtifactSHA256) {
		return zero, invalidPostgresConsumedEnableOriginal()
	}
	version, postmaster, err := effects.probe(ctx, before)
	if err != nil {
		return zero, err
	}
	after, err := effects.inspectStarted(ctx, grant)
	if err != nil {
		return zero, err
	}
	if before != after || version == "" || postmaster.IsZero() ||
		postmaster.Before(after.StartedAt.Truncate(time.Microsecond)) {
		return zero, invalidPostgresConsumedEnableOriginal()
	}
	at := time.Now().UTC()
	deadline, _ := ctx.Deadline()
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if postmaster.After(at) || !at.Before(deadline) {
		return zero, invalidPostgresConsumedEnableOriginal()
	}
	return PostgresConsumedEnableOriginalServing{RetiredRevision: input.RetiredRevision, StartRevision: grant.Revision,
		Original: after, StableAlias: effects.stableAlias, NetworkName: effects.networkName, ServerVersion: version,
		PostmasterStartedAt: postmaster, ObservedAt: at, CandidateAbsent: true, ServingPrimary: true}, nil
}

func validPostgresConsumedEnableOriginalGrant(
	ctx context.Context,
	input PostgresConsumedEnableOriginalInput,
	grant PostgresConsumedEnableOriginalGrant,
) bool {
	if ctx == nil {
		return false
	}
	deadline, bounded := ctx.Deadline()
	preflight := grant.Preflight
	return bounded && grant.Revision > input.RetiredRevision && preflight.RetiredRevision == input.RetiredRevision &&
		preflight.CandidateAbsent && samePostgresConsumedEnableOriginal(preflight.Original, input.Retirement.Inspection.Original) &&
		!preflight.ObservedAt.Before(input.Retired.ObservedAt) && !grant.AdmittedAt.Before(preflight.ObservedAt) &&
		grant.AdmittedAt.Before(
			deadline,
		) && !grant.AdmittedAt.After(time.Now()) && !grant.AdmittedAt.IsZero() && grant.ExpiresAt.After(grant.AdmittedAt)
}

func validPostgresConsumedEnableRetirementReceipt(input PostgresConsumedEnableOriginalInput, now time.Time) bool {
	retirement, retired := input.Retirement, input.Retired
	candidate := retirement.Inspection.Candidate
	return input.RetiredRevision > retirement.CleanupRevision &&
		retired.ForwardAttemptID == retirement.Scope.Forward.ID &&
		retired.VerifiedRevision == retirement.InspectionRevision &&
		retired.CleanupRevision == retirement.CleanupRevision &&
		retired.ContainerID == candidate.ContainerID &&
		retired.VolumeID == candidate.DataVolumeID &&
		retired.DockerName == candidate.DataDockerName &&
		retired.Device == candidate.DataDevice &&
		retired.Inode == candidate.DataInode &&
		!retired.ObservedAt.Before(retirement.CleanupAdmittedAt) &&
		!retired.ObservedAt.After(now) &&
		!retired.ObservedAt.IsZero()
}
