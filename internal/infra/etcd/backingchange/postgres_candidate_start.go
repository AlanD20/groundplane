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

const postgresCandidateStartKind = "backing-change-postgres-candidate-start"

type PostgresCandidateStartRequest struct {
	GrantRevision int64                                 `json:"grant_revision"`
	Candidate     executionplan.DormantBackingCandidate `json:"candidate"`
}

type PreparedPostgresCandidateStart struct {
	Change         workqueue.Change
	ReplayRevision int64
	AdmittedAt     time.Time
}

type storedPostgresCandidateStart struct {
	Attempt        AttemptRef                    `json:"attempt"`
	Request        PostgresCandidateStartRequest `json:"request"`
	FinalDataProof workexecution.Input           `json:"final_data_proof"`
	AdmittedAt     time.Time                     `json:"admitted_at"`
}

func postgresCandidateStartKey(workID string) string {
	return StateKey(workID) + "/postgres-enable/start"
}

// PreparePostgresCandidateStart admits the first start of exactly the dormant
// runtime after verified final data under the pending EnableCandidate grant.
// The caller commits with current session guards before dispatch. A replay
// reports the first admission and grants no second Docker call.
func (repository *Repository) PreparePostgresCandidateStart(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresCandidateStartRequest, at time.Time,
) (PreparedPostgresCandidateStart, error) {
	var zero PreparedPostgresCandidateStart
	if request.GrantRevision <= 0 {
		return zero, conflict("PostgreSQL candidate start requires its exact EnableCandidate grant")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if (plan.Mode != change.Direct && plan.Mode != change.Managed) || !plan.Operation.ReplacesFromRecoveryPoint() ||
		len(cutover.Receipts) != 3 ||
		cutover.Pending == nil ||
		cutover.Pending.Step != change.EnableCandidate ||
		cutover.Receipts[2].Effect.Step != change.VerifyFinalData ||
		loaded.stateRevision != request.GrantRevision ||
		loaded.view.Checkpoint.Record == nil ||
		at.Before(loaded.view.Checkpoint.Record.RecordedAt) {
		return zero, conflict(
			"PostgreSQL candidate start requires a committed enable grant after final-data verification",
		)
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, cutover.Pending.Sequence, at)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(grant.Inputs)
	if grant.ReplayRevision != request.GrantRevision || grant.Effect != *cutover.Pending {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, conflict("PostgreSQL candidate start requires its original committed enable grant")
	}
	finalData := cutover.Receipts[2]
	verified, _, guards, err := readPostgresRestoreEvidence[storedPostgresFinalData](ctx, repository, ref, revision,
		finalData, postgresFinalDataKey(ref.WorkID), postgresFinalDataKind)
	if err != nil {
		return zero, err
	}
	if verified.Attempt != ref || verified.Request.Candidate != request.Candidate ||
		verified.Request.Artifact != *plan.RestoreArtifact ||
		verified.FenceProof != cutover.Receipts[1].Proof ||
		grant.Effect.After != finalData.Proof {
		return zero, conflict("PostgreSQL candidate start differs from the verified final runtime and artifact")
	}
	fenceGuards, err := repository.readPostgresRestoreFenceProof(ctx, ref, revision, cutover.Receipts[1])
	if err != nil {
		return zero, err
	}
	candidate, candidateGuards, err := repository.postgresFenceCandidate(ctx, ref, revision, loaded, "")
	if err != nil {
		return zero, err
	}
	if candidate != request.Candidate || cutover.Receipts[0].Observed != grant.Effect.Target {
		return zero, conflict("PostgreSQL candidate start differs from the committed dormant runtime")
	}
	key := postgresCandidateStartKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	record := storedPostgresCandidateStart{
		Attempt:        ref,
		Request:        request,
		FinalDataProof: finalData.Proof,
		AdmittedAt:     at.UTC(),
	}
	condition := keyvalue.Condition{Key: key}
	if value := values[0]; value != nil {
		saved, err := decode[storedPostgresCandidateStart](postgresCandidateStartKind, value, key, revision)
		record.AdmittedAt = saved.AdmittedAt
		if err != nil || value.Version != 1 || value.ModRevision <= request.GrantRevision ||
			saved.AdmittedAt.IsZero() ||
			saved.AdmittedAt.After(at) ||
			saved != record {
			return zero, conflict("PostgreSQL candidate start differs from its first durable admission")
		}
		condition.ModRevision = value.ModRevision
	}
	guards, err = JoinPostgresCredentialReadConditions(grant.Change.Conditions, guards, fenceGuards,
		candidateGuards, []keyvalue.Condition{condition})
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresCandidateStart{Change: workqueue.Change{Conditions: guards},
		ReplayRevision: condition.ModRevision, AdmittedAt: record.AdmittedAt}
	if prepared.ReplayRevision != 0 {
		return prepared, nil
	}
	raw, err := encode(postgresCandidateStartKind, record)
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return prepared, nil
}
