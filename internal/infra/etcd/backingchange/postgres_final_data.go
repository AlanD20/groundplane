package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresFinalDataKind = "backing-change-postgres-final-data"

type PostgresFinalDataRequest struct {
	GrantRevision int64                                 `json:"grant_revision"`
	ObservedAt    time.Time                             `json:"observed_at"`
	Candidate     executionplan.DormantBackingCandidate `json:"candidate"`
	Artifact      workexecution.Input                   `json:"artifact"`
}

type PreparedPostgresFinalDataReceipt struct {
	PreparedReceipt
	Receipt change.Receipt
}

type storedPostgresFinalData struct {
	Attempt    AttemptRef               `json:"attempt"`
	Request    PostgresFinalDataRequest `json:"request"`
	FenceProof workexecution.Input      `json:"fence_proof"`
}

func postgresFinalDataKey(workID string) string { return StateKey(workID) + "/postgres-final-data" }

// PreparePostgresFinalDataReceipt consumes the authenticated Agent's fresh
// readback of the verified dormant candidate after the old writer was
// excluded. The immutable proof relies on the selected historical archive,
// and establishes no replication or predecessor commit boundary.
func (repository *Repository) PreparePostgresFinalDataReceipt(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresFinalDataRequest, at time.Time,
) (PreparedPostgresFinalDataReceipt, error) {
	var zero PreparedPostgresFinalDataReceipt
	if request.GrantRevision <= 0 || request.ObservedAt.IsZero() || request.Artifact.Validate() != nil {
		return zero, conflict(
			"PostgreSQL final-data verification requires its exact grant and selected historical artifact",
		)
	}
	request.ObservedAt = request.ObservedAt.UTC()
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if (plan.Mode != change.Direct && plan.Mode != change.Managed) ||
		(plan.Operation != change.RestoreInstance && plan.Operation != change.ReplaceWithDatabase) ||
		plan.RestoreArtifact == nil || len(cutover.Receipts) < 2 ||
		cutover.Receipts[1].Effect.Step != change.FenceOriginal || request.Artifact != *plan.RestoreArtifact {
		return zero, conflict("PostgreSQL final-data verification requires the fenced restore and exact artifact")
	}
	fence := cutover.Receipts[1]
	key := postgresFinalDataKey(ref.WorkID)
	if len(cutover.Receipts) > 2 {
		receipt := cutover.Receipts[2]
		saved, savedRevision, guards, err := readPostgresRestoreEvidence[storedPostgresFinalData](
			ctx,
			repository,
			ref,
			revision,
			receipt,
			key,
			postgresFinalDataKind,
		)
		if err != nil {
			return zero, err
		}
		if saved != (storedPostgresFinalData{Attempt: ref, Request: request, FenceProof: fence.Proof}) ||
			receipt.Effect.Step != change.VerifyFinalData {
			return zero, conflict("PostgreSQL final-data replay differs from the original verified observation")
		}
		prepared, err := repository.PrepareReceipt(
			ctx,
			ref,
			revision,
			Report{Receipt: receipt, GrantRevision: request.GrantRevision},
			at,
		)
		if err != nil {
			return zero, err
		}
		if prepared.ReplayRevision != savedRevision {
			return zero, conflict("PostgreSQL final-data proof was not committed with its native receipt")
		}
		prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, guards)
		if err != nil {
			return zero, err
		}
		return PreparedPostgresFinalDataReceipt{PreparedReceipt: prepared, Receipt: receipt}, nil
	}
	if cutover.Pending == nil || cutover.Pending.Step != change.VerifyFinalData ||
		cutover.Pending.After != fence.Proof ||
		cutover.Pending.FinalCommit != (workexecution.Input{}) ||
		loaded.stateRevision != request.GrantRevision ||
		loaded.view.Checkpoint.Record == nil ||
		request.ObservedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		request.ObservedAt.After(at) ||
		!request.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, conflict("PostgreSQL final-data observation differs from its pending grant or observation window")
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, cutover.Pending.Sequence, at)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(grant.Inputs)
	if grant.ReplayRevision != request.GrantRevision || grant.Effect != *cutover.Pending {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, conflict("PostgreSQL final-data verification requires its original committed grant")
	}
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(grant.Inputs.Artifact, request.Artifact)
	if err != nil {
		return zero, err
	}
	if executionplan.ValidatePostgresBackingRestoreArtifact(plan, artifact) != nil {
		return zero, conflict("PostgreSQL final-data verification requires a selected PostgreSQL archive")
	}
	fenceGuards, err := repository.readPostgresRestoreFenceProof(ctx, ref, revision, fence)
	if err != nil {
		return zero, err
	}
	candidate, candidateGuards, err := repository.postgresFenceCandidate(ctx, ref, revision, loaded, "")
	if err != nil {
		return zero, err
	}
	if candidate != request.Candidate || cutover.Receipts[0].Observed != grant.Effect.Target {
		return zero, conflict("PostgreSQL final-data observation differs from the committed dormant candidate")
	}
	raw, err := encode(
		postgresFinalDataKind,
		storedPostgresFinalData{Attempt: ref, Request: request, FenceProof: fence.Proof},
	)
	if err != nil {
		return zero, err
	}
	receipt := change.Receipt{
		Effect:   grant.Effect,
		Observed: grant.Effect.Target,
		Proof:    evidence(raw, grant.Effect.Plan),
	}
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: request.GrantRevision},
		at,
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	proof := workqueue.Change{Conditions: append(candidateGuards, fenceGuards...)}
	proof.Conditions = append(proof.Conditions, keyvalue.Condition{Key: key})
	proof.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	joined, err := workqueue.JoinChanges(prepared.Change, grant.Change, proof)
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change = joined
	return PreparedPostgresFinalDataReceipt{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func (repository *Repository) readPostgresRestoreFenceProof(ctx context.Context, ref AttemptRef, revision int64,
	fence change.Receipt,
) ([]keyvalue.Condition, error) {
	record, _, guards, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](ctx, repository, ref, revision,
		fence, postgresFenceReceiptKey(ref.WorkID), postgresFenceReceiptKind)
	if err != nil {
		return nil, err
	}
	if record.Attempt != ref || fence.Effect.Step != change.FenceOriginal ||
		fence.FinalCommit != (workexecution.Input{}) {
		return nil, conflict("PostgreSQL historical restore requires the original exact exclusive writer fence")
	}
	return guards, nil
}

// readPostgresRestoreEvidence opens a typed witness only if its bytes are
// covered by the native receipt committed in the same revision.
func readPostgresRestoreEvidence[T any](ctx context.Context, repository *Repository, ref AttemptRef, revision int64,
	receipt change.Receipt, key, kind string,
) (T, int64, []keyvalue.Condition, error) {
	var zero T
	receiptKey, grantKey := ReceiptKey(
		ref.WorkID,
		receipt.Effect.Sequence,
	), GrantKey(
		ref.WorkID,
		receipt.Effect.Sequence,
	)
	values, err := repository.readExact(ctx, revision, key, receiptKey, grantKey)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(values)
	witness, err := decode[T](kind, values[0], key, revision)
	if err != nil || values[0].Version != 1 || receipt.Proof != evidence(values[0].Value, receipt.Effect.Plan) {
		return zero, 0, nil, conflict("PostgreSQL restore evidence differs from its native receipt")
	}
	native, err := decode[storedReceipt](receiptKind, values[1], receiptKey, revision)
	if err != nil || values[1].Version != 1 || values[0].ModRevision != values[1].ModRevision ||
		native.Attempt != ref || native.Report.Receipt != receipt || native.Report.GrantRevision <= 0 ||
		native.Report.GrantRevision >= values[1].ModRevision {
		return zero, 0, nil, conflict("PostgreSQL restore evidence was not committed with its native receipt")
	}
	grant, err := decode[storedGrant](grantKind, values[2], grantKey, revision)
	if err != nil || values[2].Version != 1 || values[2].ModRevision != native.Report.GrantRevision ||
		grant.Attempt != ref || grant.Effect != receipt.Effect {
		return zero, 0, nil, conflict("PostgreSQL restore evidence has no matching native grant")
	}
	recorded := values[0].ModRevision
	return witness, recorded, []keyvalue.Condition{{Key: key, ModRevision: recorded},
		{Key: receiptKey, ModRevision: recorded}, {Key: grantKey, ModRevision: values[2].ModRevision}}, nil
}
