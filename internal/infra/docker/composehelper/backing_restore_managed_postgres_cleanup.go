package composehelper

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresDormantCleanupInput struct {
	Bound            executionplan.BoundBackingChange
	Forward          workexecution.Attempt
	Replacement      workexecution.Identity
	VerifiedRevision int64
	RuntimeInput     []byte
	VolumeRoot       string
}

type FencedManagedPostgresDormantCleanupInput struct {
	ManagedPostgresDormantCleanupInput
	FenceRevision   int64
	PhaseRevision   int64
	OriginalFence   backingfence.Observation
	FenceShutdownAt time.Time
	FenceExpiresAt  time.Time
}

type ManagedPostgresDormantCleanupObservation struct {
	Candidate       executionplan.DormantBackingCandidate
	CandidateAbsent bool
	VolumeAbsent    bool
	DirectoryAbsent bool
	Original        backingfence.Observation
	EndpointEpoch   uint64
	ConfigSHA256    string
	ObservedAt      time.Time
}

type ManagedPostgresDormantCleanupGrant struct {
	VerifiedRevision     int64
	FenceRevision        int64
	PhaseRevision        int64
	PriorCleanupRevision int64
	Revision             int64
	AdmittedAt           time.Time
	ExpiresAt            time.Time
	Replay               bool
}

type ManagedPostgresDormantCleanupReadback struct {
	ManagedPostgresDormantCleanupObservation
	VerifiedRevision int64
	CleanupRevision  int64
	FenceRevision    int64
	PhaseRevision    int64
}

type AdmitManagedPostgresDormantCleanup func(context.Context, ManagedPostgresDormantCleanupObservation) (ManagedPostgresDormantCleanupGrant, error)

func (observation ManagedPostgresDormantCleanupObservation) retired() bool {
	return observation.CandidateAbsent && observation.VolumeAbsent && observation.DirectoryAbsent
}

func (observation ManagedPostgresDormantCleanupObservation) follows(
	prior ManagedPostgresDormantCleanupObservation,
) bool {
	return !observation.ObservedAt.Before(prior.ObservedAt) &&
		(!prior.CandidateAbsent || observation.CandidateAbsent) &&
		(!prior.VolumeAbsent || observation.VolumeAbsent) &&
		(!prior.DirectoryAbsent || observation.DirectoryAbsent)
}

// RemoveManagedPostgresDormantCandidate operates only at the verified but
// unfenced checkpoint. The caller authenticates the replacement process and
// holds the Backing lifecycle claim until the exact cleanup receipt settles.
func RemoveManagedPostgresDormantCandidate(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresDormantCleanupInput,
	admit AdmitManagedPostgresDormantCleanup,
) (ManagedPostgresDormantCleanupReadback, error) {
	return removeManagedPostgresDormantCandidateRuntime(ctx, commands, input, nil, admit)
}

// RemoveFencedManagedPostgresDormantCandidate retires a never-started candidate
// after the original is cleanly stopped. The authenticated grant must exclude
// any Start dispatch and later authority, including after an Enable grant.
// This helper cannot start a server or change routing.
func RemoveFencedManagedPostgresDormantCandidate(
	ctx context.Context,
	commands runner.Runner,
	input FencedManagedPostgresDormantCleanupInput,
	admit AdmitManagedPostgresDormantCleanup,
) (ManagedPostgresDormantCleanupReadback, error) {
	return removeManagedPostgresDormantCandidateRuntime(
		ctx,
		commands,
		input.ManagedPostgresDormantCleanupInput,
		&input,
		admit,
	)
}

func removeManagedPostgresDormantCandidateRuntime(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresDormantCleanupInput,
	fenced *FencedManagedPostgresDormantCleanupInput,
	admit AdmitManagedPostgresDormantCleanup,
) (_ ManagedPostgresDormantCleanupReadback, resultErr error) {
	var zero ManagedPostgresDormantCleanupReadback
	if ctx == nil || commands == nil || admit == nil {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	spec, err := openManagedPostgresDormantCleanup(input, fenced)
	if err != nil {
		return zero, err
	}
	candidate := *input.Bound.VerifiedPostgresCandidate
	at, err := ids.Timestamp(ids.KindAttempt, input.Forward.ID)
	if err != nil {
		return zero, err
	}
	intent, err := hex.DecodeString(input.Forward.Input.SHA256)
	if err != nil {
		return zero, err
	}
	operation := "retire-managed-postgres-dormant"
	if fenced != nil {
		operation = "retire-managed-postgres-fenced-dormant"
	}
	path := environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest{TaskID: input.Forward.TaskID,
		OperationID:  ids.DeriveAt(ids.KindOperation, at, input.Forward.ID, operation),
		IntentSHA256: intent, VolumeRoot: input.VolumeRoot, VolumeDir: spec.artifact.AuthorizedVolumeDir,
		VolumeID: candidate.DataVolumeID, ComposeKey: spec.data.GetComposeName()}
	identity := environmentdirectoryhelper.AdoptedManagedVolumeIdentity{
		Device: candidate.DataDevice, Inode: candidate.DataInode, PriorComposeKey: input.Bound.ManagedEndpoint.OriginalVolumeKey,
	}
	observer, err := localPostgresRollbackObserver(input.Replacement.AgentID, input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	engine, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	local := postgresRollbackAgentRunner{Runner: commands}
	inspectOriginal := func(ctx context.Context) (backingfence.Observation, error) {
		if fenced != nil {
			return inspectFencedManagedPostgresCleanupOriginal(
				ctx,
				local,
				input,
				spec.network,
				engine,
				proxy,
				fenced.OriginalFence,
			)
		}
		if input.Bound.ManagedPredecessorAbsence != nil {
			return inspectMissingManagedPostgresCleanupOriginal(ctx, local, input, spec, observer, engine, proxy)
		}
		return inspectManagedPostgresCleanupOriginal(ctx, local, input, spec.network, engine, proxy)
	}
	return removeManagedPostgresDormantCandidate(ctx, input, fenced, admit, managedPostgresDormantCleanupEffects{
		inspect: func(ctx context.Context) (ManagedPostgresDormantCleanupObservation, error) {
			return inspectManagedPostgresDormantCleanup(
				ctx,
				local,
				input,
				spec,
				observer,
				inspectOriginal,
				path,
				identity,
			)
		},
		remove: func(ctx context.Context) error {
			check := func(ctx context.Context) error {
				_, err := inspectOriginal(ctx)
				return err
			}
			verify := func(ctx context.Context) error {
				return inspectManagedRestoreDormantContainer(ctx, local, spec, candidate.ContainerID,
					candidate.ConfigSHA256, *input.Bound.ManagedEndpoint, *input.Forward.StartedAt)
			}
			return retireDormantPostgresArtifactsWithVerifier(
				ctx,
				local,
				spec,
				observer,
				candidate,
				path,
				identity,
				check,
				verify,
			)
		},
	})
}

func openManagedPostgresDormantCleanup(
	input ManagedPostgresDormantCleanupInput,
	fenced *FencedManagedPostgresDormantCleanupInput,
) (dormantPostgresSpec, error) {
	var zero dormantPostgresSpec
	bound, forward, replacement := input.Bound, input.Forward, input.Replacement
	if !matchesManagedPostgresRestoreAttempt(bound, forward) || forward.Validate() != nil ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent ||
		replacement.HostID != forward.Executor.HostID || replacement.Generation <= forward.Executor.Generation ||
		input.VerifiedRevision <= 0 || len(bound.Cutover.Receipts) == 0 ||
		bound.StartedPostgresCandidate != nil || bound.StartedPostgresDispatchRevision != 0 ||
		bound.VerifiedPostgresCandidate == nil {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	if fenced == nil {
		if len(bound.Cutover.Receipts) != 1 || bound.Cutover.Pending != nil || bound.PendingGrantRevision != 0 {
			return zero, invalidManagedPostgresDormantCleanup()
		}
	} else if !validFencedManagedPostgresCleanupPhase(*fenced) {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	candidate := *bound.VerifiedPostgresCandidate
	reference, err := candidate.Generation()
	verified := bound.Cutover.Receipts[0]
	if err != nil || verified.Effect.Step != backingchange.VerifyCandidate ||
		verified.Proof != reference.Runtime || verified.Observed != reference {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	return openManagedPostgresCandidateRuntime(bound, input.RuntimeInput, input.VolumeRoot, candidate)
}

type managedPostgresDormantCleanupEffects struct {
	inspect func(context.Context) (ManagedPostgresDormantCleanupObservation, error)
	remove  func(context.Context) error
}

func removeManagedPostgresDormantCandidate(
	ctx context.Context,
	input ManagedPostgresDormantCleanupInput,
	fenced *FencedManagedPostgresDormantCleanupInput,
	admit AdmitManagedPostgresDormantCleanup,
	effects managedPostgresDormantCleanupEffects,
) (ManagedPostgresDormantCleanupReadback, error) {
	var zero ManagedPostgresDormantCleanupReadback
	before, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !validManagedPostgresDormantCleanupObservation(input, before, fenced) {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	grant, err := admit(ctx, before)
	if err != nil {
		return zero, err
	}
	if !validManagedPostgresDormantCleanupGrant(ctx, input, grant) ||
		!validManagedPostgresCleanupCustody(fenced, grant, before) {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	var removeErr error
	if !grant.Replay && !before.retired() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
		current, err := effects.inspect(ctx)
		if err != nil {
			return zero, err
		}
		if !validManagedPostgresDormantCleanupObservation(input, current, fenced) || !current.follows(before) ||
			!validManagedPostgresCleanupCustody(fenced, grant, current) ||
			ctx.Err() != nil || !time.Now().Before(grant.ExpiresAt) {
			return zero, invalidManagedPostgresDormantCleanup()
		}
		if !current.retired() {
			removeErr = effects.remove(ctx)
		}
	}
	after, err := effects.inspect(ctx)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindRequestFailed, removeErr, err)
	}
	if !validManagedPostgresDormantCleanupObservation(input, after, fenced) || !after.retired() ||
		!after.follows(before) || ctx.Err() != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, removeErr, invalidManagedPostgresDormantCleanup())
	}
	return ManagedPostgresDormantCleanupReadback{ManagedPostgresDormantCleanupObservation: after,
		VerifiedRevision: grant.VerifiedRevision, CleanupRevision: grant.Revision,
		FenceRevision: grant.FenceRevision, PhaseRevision: grant.PhaseRevision}, nil
}

func validManagedPostgresDormantCleanupGrant(ctx context.Context, input ManagedPostgresDormantCleanupInput,
	grant ManagedPostgresDormantCleanupGrant,
) bool {
	now := time.Now()
	return ctx.Err() == nil && grant.VerifiedRevision == input.VerifiedRevision &&
		grant.Revision > grant.VerifiedRevision &&
		!grant.AdmittedAt.IsZero() &&
		grant.AdmittedAt.Location() == time.UTC &&
		!grant.AdmittedAt.Before(*input.Forward.StartedAt) &&
		grant.ExpiresAt.Location() == time.UTC &&
		grant.ExpiresAt.After(grant.AdmittedAt) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= executionplan.ManagedPostgresDormantCleanupWindow &&
		(grant.Replay || now.Before(grant.ExpiresAt))
}

func validManagedPostgresDormantCleanupObservation(
	input ManagedPostgresDormantCleanupInput,
	observed ManagedPostgresDormantCleanupObservation,
	fenced *FencedManagedPostgresDormantCleanupInput,
) bool {
	original := *input.Bound.ManagedPostgresPriorTopology()
	startMatches := observed.Original.StartedAt.Equal(original.Primary.StartedAt)
	if input.Bound.ManagedPredecessorAbsence != nil {
		startMatches = observed.Original.StartedAt.IsZero()
	}
	if observed.Candidate != *input.Bound.VerifiedPostgresCandidate ||
		observed.Original.ContainerID != original.Primary.ContainerID ||
		!startMatches ||
		observed.EndpointEpoch != original.Route.Generation ||
		observed.ConfigSHA256 != original.ConfigSHA256 ||
		!observed.CandidateAbsent && observed.VolumeAbsent ||
		!observed.VolumeAbsent && observed.DirectoryAbsent ||
		observed.ObservedAt.Location() != time.UTC ||
		observed.ObservedAt.Before(*input.Forward.StartedAt) {
		return false
	}
	if fenced != nil {
		return sameManagedPostgresCleanupFence(observed.Original, fenced.OriginalFence)
	}
	if input.Bound.ManagedPredecessorAbsence != nil {
		return observed.Original.Status == backingfence.Absent && observed.Original.FinishedAt.IsZero()
	}
	return observed.Original.Status == backingfence.Running &&
		observed.Original.RestartDisabled == (original.Primary.RestartPolicy.Name == "no")
}

func invalidManagedPostgresDormantCleanup() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL dormant cleanup requires its exact unused candidate, retained original and unchanged endpoint",
	)
}
