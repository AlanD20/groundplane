package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// FenceManagedPostgresPredecessor applies only the pending native fence under
// the caller's exclusive lifecycle claim. It retains the original directory
// and stable proxy route and requires readback of the still-dormant candidate
// on each new dispatch.
func FenceManagedPostgresPredecessor(
	ctx context.Context,
	commands runner.Runner,
	assignment *agentpb.BackingChangeAssignment,
	binding PostgresInstanceFenceBinding,
	candidate executionplan.DormantBackingCandidate,
	volumeRoot string,
	record func(context.Context, PostgresInstanceFenceMutation) error,
) (_ PostgresInstanceFenceObservation, resultErr error) {
	var zero PostgresInstanceFenceObservation
	started := binding.Attempt
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, started.Executor)
	if err != nil {
		return zero, err
	}
	if ctx == nil || commands == nil || record == nil || bound.Plan.Mode != backingchange.Managed ||
		bound.ManagedPostgresPriorTopology() == nil || !workexecution.SameAssignment(bound.Attempt, started) ||
		(bound.Attempt.StartedAt != nil && (started.StartedAt == nil || !bound.Attempt.StartedAt.Equal(*started.StartedAt))) ||
		bound.Attempt.FinishedAt != nil || len(bound.Cutover.Receipts) > 1 ||
		validatePostgresInstanceFenceBinding(bound.Plan, binding, time.Now()) != nil {
		return zero, invalidPostgresInstanceFence()
	}
	if bound.Cutover.Pending != nil && len(bound.Cutover.Receipts) == 1 &&
		(*bound.Cutover.Pending != binding.Effect || bound.PendingGrantRevision != binding.GrantRevision) {
		return zero, invalidPostgresInstanceFence()
	}
	generation, err := candidate.Generation()
	if err != nil || generation != binding.Candidate.Observed || generation.Runtime != binding.Candidate.Proof ||
		(bound.VerifiedPostgresCandidate != nil && *bound.VerifiedPostgresCandidate != candidate) ||
		(len(bound.Cutover.Receipts) == 1 && bound.Cutover.Receipts[0] != binding.Candidate) {
		return zero, invalidPostgresInstanceFence()
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	reopenCandidate := func(ctx context.Context) error {
		return composehelper.VerifyManagedPostgresFenceCandidate(
			ctx,
			commands,
			bound,
			assignment.GetRuntimeInput(),
			volumeRoot,
			candidate,
			*started.StartedAt,
		)
	}
	if err := reopenCandidate(ctx); err != nil {
		return zero, err
	}
	if bound.ManagedPredecessorAbsence != nil {
		proof, err := verifyManagedPostgresPredecessorAbsence(
			ctx,
			commands,
			volumeRoot,
			*bound.ManagedPredecessorAbsence,
			candidate,
			reopenCandidate,
		)
		if err != nil {
			return zero, err
		}
		return PostgresInstanceFenceObservation{Binding: binding, ObservedAt: time.Now().UTC(), Absence: &proof}, nil
	}
	original := bound.ManagedPredecessor
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	cut := preparedPostgresInstanceFence{
		binding:         binding,
		target:          &original.Primary,
		expectedStorage: original.PrimaryStorage,
	}
	return cut.fence(ctx, engine, func(ctx context.Context, mutation PostgresInstanceFenceMutation) error {
		if err := reopenCandidate(ctx); err != nil {
			return err
		}
		return record(ctx, mutation)
	}, func(ctx context.Context, target backingchange.FenceTarget) (backingchange.PostgresStorageIdentity, error) {
		observed, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, target)
		return backingchange.PostgresStorageIdentity{Device: observed.Device, Inode: observed.Inode}, err
	})
}

// VerifyManagedPostgresDormantPredecessorAbsence rechecks the entire Managed
// fence before final-data evidence is reported. The candidate stays dormant.
func VerifyManagedPostgresDormantPredecessorAbsence(
	ctx context.Context,
	commands runner.Runner,
	bound executionplan.BoundBackingChange,
	runtimeInput []byte,
	volumeRoot string,
	candidate executionplan.DormantBackingCandidate,
	startedAt time.Time,
) error {
	if bound.ManagedPredecessorAbsence == nil {
		return invalidPostgresInstanceFence()
	}
	_, err := verifyManagedPostgresPredecessorAbsence(
		ctx,
		commands,
		volumeRoot,
		*bound.ManagedPredecessorAbsence,
		candidate,
		func(ctx context.Context) error {
			return composehelper.VerifyManagedPostgresFenceCandidate(
				ctx,
				commands,
				bound,
				runtimeInput,
				volumeRoot,
				candidate,
				startedAt,
			)
		},
	)
	return err
}

func verifyManagedPostgresPredecessorAbsence(ctx context.Context, commands runner.Runner, volumeRoot string,
	scope backingchange.ManagedPostgresPredecessorAbsence, candidate executionplan.DormantBackingCandidate,
	attest func(context.Context) error,
) (_ backingfence.AbsenceReceipt, resultErr error) {
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return backingfence.AbsenceReceipt{}, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return engine.ProveMissingManagedDormantPostgres(ctx, commands, scope, candidate, attest)
}

// VerifyManagedPostgresStartedWriterBoundary checks the same predecessor
// variant after the candidate starts. A reviewed missing primary is proved by
// a fresh census of the single exact private candidate and proxy.
func VerifyManagedPostgresStartedWriterBoundary(
	ctx context.Context,
	commands runner.Runner,
	bound executionplan.BoundBackingChange,
	volumeRoot string,
	candidate executionplan.StartedBackingPostgresCandidate,
	expectedEpoch uint64,
) (resultErr error) {
	if bound.ManagedPredecessorAbsence == nil {
		if bound.ManagedPredecessor == nil {
			return invalidPostgresInstanceFence()
		}
		return VerifyManagedPostgresPredecessorFence(ctx, volumeRoot, *bound.ManagedPredecessor)
	}
	if bound.ManagedEndpoint == nil {
		return invalidPostgresInstanceFence()
	}
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return engine.ProveMissingManagedStartedPostgres(
		ctx,
		commands,
		*bound.ManagedPredecessorAbsence,
		bound.Plan,
		*bound.ManagedEndpoint,
		bound.Runtime,
		candidate,
		backingchange.RestartPolicy{Name: "no"},
		expectedEpoch,
	)
}

// VerifyManagedPostgresPredecessorFence reopens the prior primary without
// authorizing a Docker effect. A missing container is insufficient because
// Managed restore retains the clean stopped original for rollback.
func VerifyManagedPostgresPredecessorFence(ctx context.Context, volumeRoot string,
	original backingchange.ManagedPostgresTopology,
) (resultErr error) {
	if ctx == nil || original.Validate() != nil {
		return invalidPostgresInstanceFence()
	}
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	before, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, original.Primary)
	if err != nil {
		return err
	}
	if before.Device != original.PrimaryStorage.Device || before.Inode != original.PrimaryStorage.Inode {
		return invalidPostgresInstanceFence()
	}
	observed, err := engine.Inspect(ctx, original.Primary)
	if err != nil {
		return err
	}
	if observed.Status != backingfence.Exited || !observed.Fenced() || observed.ExitCode != 0 {
		return invalidPostgresInstanceFence()
	}
	after, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, original.Primary)
	if err != nil {
		return err
	}
	if before != after {
		return invalidPostgresInstanceFence()
	}
	return nil
}
