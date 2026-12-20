package backingchange

import (
	"bytes"
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

type PreparedManagedPostgresDormantCleanup struct {
	PreparedPostgresDormantCleanup
	Authority      change.ManagedEndpointAuthority
	AuthorityInput workexecution.Input
}

// PrepareInterruptedManagedPostgresDormantCleanup reserves candidate-only
// cleanup for the replacement process before an original fence is dispatched.
// The caller must commit the returned change with authenticated session guards.
func (repository *Repository) PrepareInterruptedManagedPostgresDormantCleanup(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedManagedPostgresDormantCleanup, error) {
	var zero PreparedManagedPostgresDormantCleanup
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint
	sequence := dormantCleanupCheckpointSequence(loaded.state)
	at = at.UTC()
	if view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation || view.Work.Item.Item.Phase != workexecution.Running ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		plan.Mode != change.Managed || plan.Operation != change.RestoreInstance ||
		sequence == 0 || checkpoint.Record == nil ||
		checkpoint.Record.Sequence != sequence || checkpoint.Revision != loaded.stateRevision ||
		!recordcodec.IsCanonicalUTC(at) || at.Before(checkpoint.Record.RecordedAt) {
		return zero, conflict(
			"Managed PostgreSQL dormant cleanup requires the replaced running attempt before the predecessor fence",
		)
	}
	var fence keyvalue.Condition
	var missingGuards []keyvalue.Condition
	var missingPhase int64
	if plan.PriorAbsence != nil {
		var unused bool
		missingGuards, unused, err = repository.readManagedMissingPreStartGuards(
			ctx,
			ref,
			revision,
			loaded.state,
			loaded.stateRevision,
		)
		if err != nil || !unused {
			return zero, err
		}
		missingPhase = loaded.stateRevision
	} else {
		var unused bool
		fence, unused, err = repository.readUnusedDormantFence(ctx, ref, revision, loaded.state, loaded.stateRevision)
		if err != nil || !unused {
			return zero, err
		}
	}
	authority, reference, _, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	inputs, inputGuards, err := repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		authority,
		reference,
		replacement.HostID,
		inputs.Runtime,
	)
	if err != nil {
		return zero, err
	}
	candidate, receipt, err := repository.readSealedManagedPostgresVerifiedCandidate(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if missingPhase == 0 && fence.Key == "" && receipt.ReplayRevision != loaded.stateRevision ||
		fence.Key != "" && receipt.ReplayRevision >= fence.ModRevision {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	stopped, err := repository.readDormantCleanupCheckpoint(ctx, ref, loaded, candidate.GrantRevision,
		candidate.PlacementRevision, candidate.Observed, runtime, inputs, at)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(
		receipt.Change.Conditions,
		inputGuards,
		stopped.guards,
		missingGuards,
	)
	if err != nil {
		return zero, err
	}
	verified := cutover.Receipts[0]
	expected := storedPostgresInterruptedDormantCleanupGrant{Attempt: ref, Replacement: replacement,
		Plan: cutover.Plan, CandidateGrantRevision: candidate.GrantRevision, LaunchRevision: stopped.launchRevision,
		DormantRevision: candidate.PlacementRevision, VerifiedRevision: receipt.ReplayRevision,
		UnusedFenceRevision: fence.ModRevision, MissingPhaseRevision: missingPhase, VerifiedProof: verified.Proof, RecordedAt: at}
	saved, replayRevision, guarded, err := repository.prepareDormantCleanupGrant(ctx, loaded, expected, guards)
	if err != nil {
		return zero, err
	}
	return PreparedManagedPostgresDormantCleanup{
		PreparedPostgresDormantCleanup: PreparedPostgresDormantCleanup{
			Change: guarded, Forward: attempt, Replacement: replacement, Plan: plan,
			CandidateGrant: verified.Effect, CandidateGrantRevision: candidate.GrantRevision,
			VerifiedCandidate: verified, VerifiedRevision: receipt.ReplayRevision, Dormant: candidate.Observed, Shutdown: stopped.shutdown,
			UnusedFenceRevision: fence.ModRevision, MissingPhaseRevision: missingPhase,
			Launch: stopped.launch, LaunchRevision: stopped.launchRevision, RestoreArtifact: bytes.Clone(inputs.Artifact),
			RuntimeInput: bytes.Clone(
				inputs.Runtime,
			), PriorRuntime: bytes.Clone(inputs.PriorRuntime), PriorAbsence: bytes.Clone(inputs.PriorAbsence),
			RecordedAt: saved.RecordedAt, ReplayRevision: replayRevision,
		},
		Authority: authority, AuthorityInput: reference,
	}, nil
}

// A committed fence is still unused if its exact native grant exists and
// neither operation that changes the original has a dispatch record.
// The caller also compares both rows' absence when committing cleanup.
func (repository *Repository) readUnusedDormantFence(ctx context.Context, ref AttemptRef, revision int64,
	state storedState, stateRevision int64,
) (keyvalue.Condition, bool, error) {
	var zero keyvalue.Condition
	if state.Cutover.Pending == nil {
		return zero, true, nil
	}
	if dormantCleanupCheckpointSequence(state) != 3 {
		return zero, false, conflict("dormant cleanup requires an unused Managed PostgreSQL fence")
	}
	key := GrantKey(ref.WorkID, 2)
	rows, err := repository.readExact(
		ctx,
		revision,
		key,
		postgresFenceActionKey(ref.WorkID, PostgresFenceDisableRestart),
		postgresFenceActionKey(ref.WorkID, PostgresFenceRequestShutdown),
	)
	if err != nil {
		return zero, false, err
	}
	defer keyvalue.ClearValues(rows)
	grant, err := decode[storedGrant](grantKind, rows[0], key, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != stateRevision ||
		grant != (storedGrant{Attempt: ref, Effect: *state.Cutover.Pending}) {
		return zero, false, conflict("dormant cleanup cannot reopen the exact Managed PostgreSQL fence grant")
	}
	if rows[1] != nil || rows[2] != nil {
		return zero, false, nil
	}
	return keyvalue.Condition{Key: key, ModRevision: stateRevision}, true, nil
}

func dormantCleanupCheckpointSequence(state storedState) uint64 {
	cutover := state.Cutover
	if state.Plan.Mode == change.Managed && state.Plan.PriorAbsence != nil && len(cutover.Receipts) >= 2 {
		sequence := uint64(len(cutover.Receipts)) * 2
		if cutover.Pending != nil {
			sequence++
		}
		if managedPostgresOriginalRecoveryPhase(cutover, sequence) {
			return sequence
		}
	}
	if len(cutover.Receipts) != 1 || cutover.Receipts[0].Effect.Step != change.VerifyCandidate ||
		cutover.Receipts[0].Effect.Sequence != 1 {
		return 0
	}
	if cutover.Pending == nil {
		return 2
	}
	if state.Plan.Mode == change.Managed && cutover.Pending.Step == change.FenceOriginal &&
		cutover.Pending.Sequence == 2 {
		return 3
	}
	return 0
}
