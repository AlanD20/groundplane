package backingchange

import (
	"context"
	"encoding/hex"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// InterruptedPostgresOriginalRecoveryScope is read-only. A consumed original
// candidate start is never repeated here. All claims remain tied to the
// interrupted forward attempt.
type InterruptedPostgresOriginalRecoveryScope struct {
	Forward               workexecution.Attempt
	Replacement           workexecution.Identity
	Plan                  change.Plan
	Cutover               change.Cutover
	Inputs                InstanceInputs
	Candidate             executionplan.DormantBackingCandidate
	Original              change.DirectPredecessor
	FencedOriginal        PostgresFencePresent
	FenceRevision         int64
	FinalDataRevision     int64
	EnableGrantRevision   int64
	StartDispatchRevision int64
	DispatchAdmittedAt    time.Time
	Conditions            []keyvalue.Condition
	process               [16]byte
}

type postgresOriginalRecoveryProof struct {
	candidate         executionplan.DormantBackingCandidate
	original          PostgresFencePresent
	fenceRevision     int64
	finalDataRevision int64
	guards            []keyvalue.Condition
}

// ReadInterruptedPostgresOriginalRecovery selects only a replaced Direct
// PostgreSQL instance replacement with a consumed candidate Start but without
// a running or serving candidate receipt. It cannot infer Docker state.
func (repository *Repository) ReadInterruptedPostgresOriginalRecovery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
) (InterruptedPostgresOriginalRecoveryScope, error) {
	var zero InterruptedPostgresOriginalRecoveryScope
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, cutover, plan := loaded.view, loaded.state.Cutover, loaded.state.Plan
	attempt := view.Attempt.Attempt
	if view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation || view.Work.Item.Item.Phase != workexecution.Running ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		(plan.Operation != change.RestoreInstance && plan.Operation != change.ReplaceWithDatabase) ||
		plan.Mode != change.Direct || plan.PriorRuntime == nil || plan.RestoreArtifact == nil ||
		len(cutover.Receipts) != 3 || cutover.Receipts[0].Effect.Step != change.VerifyCandidate ||
		cutover.Receipts[1].Effect.Step != change.FenceOriginal || cutover.Receipts[2].Effect.Step != change.VerifyFinalData ||
		cutover.Pending == nil || cutover.Pending.Step != change.EnableCandidate || cutover.Pending.Sequence != 4 ||
		view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 7 {
		return zero, conflict(
			"PostgreSQL original recovery requires an interrupted, fenced restore at the consumed candidate start",
		)
	}
	inputs, inputsGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	owned := false
	defer func() {
		if !owned {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	runtime, prior, err := inputs.validate(plan, ref.Executor.HostID)
	if err != nil || prior.Runtime == nil || prior.Runtime.Target.Engine != change.Postgres {
		return zero, conflict("PostgreSQL original recovery requires the exact retained original applied configuration")
	}
	if runtime.GetCompose().GetAuthorizedVolumeDir() != prior.Runtime.AuthorizedVolumeDirectory {
		return zero, conflict("PostgreSQL original recovery witness names different approved volume scopes")
	}
	proof, err := repository.readPostgresOriginalRecoveryProof(ctx, loaded, ref, *prior.Runtime)
	if err != nil {
		return zero, err
	}
	if plan.Operation == change.ReplaceWithDatabase {
		candidate := proof.candidate
		if candidate.Input != plan.CandidateInput || candidate.DataVolumeID != plan.CandidateVolume ||
			candidate.ArtifactID != runtime.GetCompose().GetArtifactId() ||
			candidate.LocalImageID != "sha256:"+hex.EncodeToString(runtime.GetLocalImageIdSha256()) ||
			(candidate.DataDevice == proof.original.Storage.Device && candidate.DataInode == proof.original.Storage.Inode) {
			return zero, conflict(
				"PostgreSQL logical original recovery differs from the verified candidate runtime and storage",
			)
		}
		// Reopen the full reviewed closure before exposing the original. The
		// failed replacement has not published retained/excluded access, so the
		// same source, consumer and credential generations must still hold.
		access, err := repository.readReviewedPostgresCandidateAccess(ctx, plan, inputs.Access, revision)
		if err != nil {
			return zero, err
		}
		defer access.Clear()
		proof.guards, err = JoinPostgresCredentialReadConditions(proof.guards, access.Conditions)
		if err != nil {
			return zero, err
		}
	}
	fence, startRev, executor, actions, err := repository.readPostgresOriginalRecoveryBoundary(
		ctx,
		loaded,
		ref,
		replacement,
		proof,
	)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(append(loaded.guards(ref), inputsGuard), proof.guards, actions)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards, err = JoinPostgresCredentialReadConditions(guards, claims)
	if err != nil {
		return zero, err
	}
	owned = true
	return InterruptedPostgresOriginalRecoveryScope{
		Forward: attempt, Replacement: replacement, Plan: plan, Cutover: cutover, Inputs: inputs, Candidate: proof.candidate, Original: *prior.Runtime,
		FencedOriginal: proof.original, FenceRevision: proof.fenceRevision, FinalDataRevision: proof.finalDataRevision,
		EnableGrantRevision: loaded.stateRevision, StartDispatchRevision: startRev, DispatchAdmittedAt: fence.AdmittedAt,
		Conditions: guards, process: executor.ProcessGeneration,
	}, nil
}

func (repository *Repository) readPostgresOriginalRecoveryProof(ctx context.Context, loaded snapshot,
	ref AttemptRef, original change.DirectPredecessor,
) (postgresOriginalRecoveryProof, error) {
	var zero postgresOriginalRecoveryProof
	revision, cutover := loaded.view.Work.ReadRevision, loaded.state.Cutover
	dormant, candidateGuards, err := repository.postgresFenceCandidate(
		ctx,
		ref,
		revision,
		loaded,
		original.Target.ContainerID,
	)
	if err != nil {
		return zero, err
	}
	fence, fencedRevision, fenceGuards, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](
		ctx,
		repository,
		ref,
		revision,
		cutover.Receipts[1],
		postgresFenceReceiptKey(ref.WorkID),
		postgresFenceReceiptKind,
	)
	if err != nil {
		return zero, err
	}
	if fence.Attempt != ref || fence.Request.Present == nil || fence.Request.Absence != nil ||
		cutover.Receipts[1].FinalCommit != (workexecution.Input{}) {
		return zero, conflict("PostgreSQL original recovery requires a committed clean present-predecessor fence")
	}
	actions, err := repository.readPostgresFenceActions(ctx, ref, revision, fence.Request.GrantRevision,
		original.Target, fence.Request.Present.Storage)
	if err != nil {
		return zero, err
	}
	if actions.DisabledRevision != fence.DisabledRevision || actions.ShutdownRevision != fence.ShutdownRevision ||
		actions.ShutdownRevision <= 0 || actions.ShutdownRevision >= fencedRevision ||
		validatePostgresFenceObservation(fence.Request, executionplan.BackingInstancePriorProof{Runtime: &original},
			dormant, actions, original.Target.StartedAt) != nil {
		return zero, conflict(
			"PostgreSQL original recovery fence no longer matches the original restarts and clean stop",
		)
	}
	final, finalRevision, finalGuards, err := readPostgresRestoreEvidence[storedPostgresFinalData](
		ctx,
		repository,
		ref,
		revision,
		cutover.Receipts[2],
		postgresFinalDataKey(ref.WorkID),
		postgresFinalDataKind,
	)
	if err != nil {
		return zero, err
	}
	if final.Attempt != ref || final.Request.Candidate != dormant ||
		final.Request.Artifact != *loaded.state.Plan.RestoreArtifact ||
		final.FenceProof != cutover.Receipts[1].Proof ||
		cutover.Pending.After != cutover.Receipts[2].Proof ||
		cutover.Pending.Target != cutover.Receipts[0].Observed ||
		finalRevision <= fencedRevision ||
		finalRevision >= loaded.stateRevision {
		return zero, conflict("PostgreSQL original recovery differs from the verified dormant and final-data scope")
	}
	guards, err := JoinPostgresCredentialReadConditions(candidateGuards, fenceGuards, finalGuards, actions.Conditions)
	if err != nil {
		return zero, err
	}
	return postgresOriginalRecoveryProof{
		candidate:         dormant,
		original:          *fence.Request.Present,
		fenceRevision:     fencedRevision,
		finalDataRevision: finalRevision,
		guards:            guards,
	}, nil
}

func (repository *Repository) readPostgresOriginalRecoveryBoundary(ctx context.Context, loaded snapshot, ref AttemptRef,
	replacement workexecution.Identity, proof postgresOriginalRecoveryProof,
) (storedPostgresCandidateStart, int64, workqueue.ExecutorRecord, []keyvalue.Condition, error) {
	var zero storedPostgresCandidateStart
	var noExecutor workqueue.ExecutorRecord
	view, pending := loaded.view, loaded.state.Cutover.Pending
	revision, workID := view.Work.ReadRevision, ref.WorkID
	executorKey, grantKey, dispatchKey := workqueue.ExecutorKey(
		replacement,
	), GrantKey(
		workID,
		4,
	), postgresCandidateStartKey(
		workID,
	)
	keys := []string{executorKey, grantKey, dispatchKey, ReceiptKey(workID, 4), postgresCandidateEnabledKey(workID),
		GrantKey(
			workID,
			5,
		), ReceiptKey(workID, 5), postgresEndpointObservedKey(workID), GrantKey(workID, 6), ReceiptKey(workID, 6),
		postgresServingKey(workID), PostgresServingPublicationKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, 0, noExecutor, nil, err
	}
	defer keyvalue.ClearValues(rows)
	executor, err := openPostgresCleanupExecutor(rows[0], executorKey, view.ExecutorRevision, replacement)
	if err != nil {
		return zero, 0, noExecutor, nil, err
	}
	grant, err := decode[storedGrant](grantKind, rows[1], grantKey, revision)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != loaded.stateRevision ||
		grant != (storedGrant{Attempt: ref, Effect: *pending}) {
		return zero, 0, noExecutor, nil, conflict(
			"PostgreSQL original recovery has no exact consumed enable checkpoint",
		)
	}
	dispatch, err := decode[storedPostgresCandidateStart](postgresCandidateStartKind, rows[2], dispatchKey, revision)
	if err != nil || rows[2].Version != 1 || rows[2].ModRevision <= loaded.stateRevision || dispatch.Attempt != ref ||
		dispatch.Request != (PostgresCandidateStartRequest{GrantRevision: loaded.stateRevision, Candidate: proof.candidate}) ||
		dispatch.FinalDataProof != pending.After || !recordcodec.IsCanonicalUTC(dispatch.AdmittedAt) ||
		dispatch.AdmittedAt.Before(
			view.Checkpoint.Record.RecordedAt,
		) || !dispatch.AdmittedAt.Before(view.Attempt.Attempt.Deadline) {
		return zero, 0, noExecutor, nil, conflict(
			"PostgreSQL original recovery requires the once-consumed exact candidate dispatch",
		)
	}
	guards := []keyvalue.Condition{{Key: executorKey, ModRevision: view.ExecutorRevision},
		{Key: grantKey, ModRevision: loaded.stateRevision}, {Key: dispatchKey, ModRevision: rows[2].ModRevision}}
	for index, value := range rows[3:] {
		if value != nil {
			return zero, 0, noExecutor, nil, conflict(
				"PostgreSQL original recovery cannot override candidate running or endpoint evidence",
			)
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+3]})
	}
	return dispatch, rows[2].ModRevision, executor, guards, nil
}
