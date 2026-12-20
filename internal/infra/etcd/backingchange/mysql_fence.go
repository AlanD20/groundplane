package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type mysqlFenceAuthority struct {
	candidate executionplan.DormantBackingCandidate
	prior     executionplan.BackingInstancePriorProof
	grant     PreparedInstanceGrant
	grantedAt time.Time
	attempt   workexecution.Attempt
	plan      change.Plan
	verified  change.Receipt
}

// PrepareMySQLFenceGrant is the MySQL-only native authority check. It requires
// the original approved runtime or its positive absence scope, the exact
// durable dormant verification, and matching reconciliation for any consumers.
// The caller must fence its authenticated session before committing.
func (repository *Repository) PrepareMySQLFenceGrant(ctx context.Context, ref AttemptRef, revision int64,
	at time.Time,
) (PreparedInstanceGrant, error) {
	authority, err := repository.loadMySQLFence(ctx, ref, revision, 0, at)
	return authority.grant, err
}

func (repository *Repository) loadMySQLFence(ctx context.Context, ref AttemptRef, revision, committedGrant int64,
	at time.Time,
) (mysqlFenceAuthority, error) {
	var zero mysqlFenceAuthority
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) != 1 ||
		cutover.Receipts[0].Effect.Step != change.VerifyCandidate || cutover.Receipts[0].Effect.Sequence != 1 ||
		cutover.Pending != nil && (cutover.Pending.Step != change.FenceOriginal || cutover.Pending.Sequence != 2) ||
		committedGrant != 0 && (cutover.Pending == nil || loaded.stateRevision != committedGrant) {
		return zero, conflict(
			"MySQL predecessor fence requires the verified Direct instance restore and its exact stage",
		)
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	runtime, prior, err := inputs.validate(plan, ref.Executor.HostID)
	if err != nil {
		return zero, err
	}
	if prior.Runtime != nil && prior.Runtime.Target.Engine != change.MySQL {
		return zero, conflict("MySQL predecessor fence requires its reviewed engine and exact connected predecessor")
	}
	candidate, candidateGuards, err := repository.readMySQLFenceCandidate(
		ctx,
		ref,
		revision,
		loaded,
		inputGuard,
		runtime,
		prior,
		at,
	)
	if err != nil {
		return zero, err
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, 2, at)
	if err != nil {
		return zero, err
	}
	if grant.Effect.Step != change.FenceOriginal || grant.Effect.Sequence != 2 ||
		grant.Effect.After != cutover.Receipts[0].Proof ||
		committedGrant != 0 && (grant.ReplayRevision != committedGrant || grant.Effect != *cutover.Pending) {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, conflict("MySQL predecessor fence differs from its original native grant")
	}
	grant.Change.Conditions, err = keyvalue.MergeExactGuards(grant.Change.Conditions, candidateGuards)
	if err != nil {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, err
	}
	var grantedAt time.Time
	if grant.ReplayRevision > 0 {
		checkpoint := loaded.view.Checkpoint.Record
		if checkpoint == nil || checkpoint.Sequence != 2*grant.Effect.Sequence-1 || checkpoint.RecordedAt.IsZero() {
			return zero, conflict("MySQL predecessor fence is missing its original grant checkpoint")
		}
		grantedAt = checkpoint.RecordedAt
	}
	return mysqlFenceAuthority{candidate: candidate, prior: prior, grant: grant, grantedAt: grantedAt,
		attempt: loaded.view.Attempt.Attempt, plan: plan, verified: cutover.Receipts[0]}, nil
}

func (repository *Repository) readMySQLFenceCandidate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	inputGuard keyvalue.Condition,
	runtime *agentpb.BackingInstanceRuntime,
	prior executionplan.BackingInstancePriorProof,
	at time.Time,
) (executionplan.DormantBackingCandidate, []keyvalue.Condition, error) {
	var zero executionplan.DormantBackingCandidate
	key := GrantKey(ref.WorkID, 1)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(values)
	stored, err := decode[storedGrant](grantKind, values[0], key, revision)
	if err != nil || values[0].Version != 1 || stored.Attempt != ref ||
		stored.Effect != loaded.state.Cutover.Receipts[0].Effect {
		return zero, nil, conflict("MySQL predecessor fence requires its original exact candidate grant")
	}
	dormant, err := repository.readVerifiedMySQLDormant(ctx, ref, revision, loaded, inputGuard, runtime,
		values[0].ModRevision, nil, at)
	if err != nil {
		return zero, nil, err
	}
	if dormant.Observation == nil || !separateMySQLFenceRuntime(*dormant.Observation, prior) {
		return zero, nil, conflict("MySQL predecessor fence cannot overlap the verified dormant candidate")
	}
	return *dormant.Observation, dormant.Change.Conditions, nil
}

func separateMySQLFenceRuntime(
	candidate executionplan.DormantBackingCandidate,
	prior executionplan.BackingInstancePriorProof,
) bool {
	if prior.Runtime != nil {
		return prior.Absence == nil && prior.Runtime.Target.Engine == change.MySQL &&
			prior.Runtime.Target.ContainerID != candidate.ContainerID && prior.Runtime.Target.DataVolumeID != candidate.DataVolumeID
	}
	return prior.Absence != nil &&
		(prior.Absence.PriorRuntime == nil || prior.Absence.PriorRuntime.ContainerID != candidate.ContainerID) &&
		(prior.Absence.RetainedVolume == nil || prior.Absence.RetainedVolume.ID != candidate.DataVolumeID)
}
