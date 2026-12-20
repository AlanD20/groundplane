package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresServingKind = environmentprojection.BackingPostgresRestoreWitnessKind

type PostgresServingRequest struct {
	GrantRevision int64                                    `json:"grant_revision"`
	Observation   executionplan.PostgresServingObservation `json:"observation"`
}

type PreparedPostgresServingReceipt struct {
	PreparedReceipt
	Receipt change.Receipt
}

type storedPostgresServing = environmentprojection.BackingPostgresRestoreWitness

func postgresServingKey(workID string) string { return StateKey(workID) + "/postgres-verify-serving" }

// PreparePostgresServingReceipt advances the final effect only after fresh
// authenticated health and version readback of the exact selected endpoint.
func (repository *Repository) PreparePostgresServingReceipt(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresServingRequest, at time.Time,
) (PreparedPostgresServingReceipt, error) {
	var zero PreparedPostgresServingReceipt
	if request.GrantRevision <= 0 || request.Observation.Validate() != nil {
		return zero, conflict("PostgreSQL serving verification requires its exact grant and healthy started runtime")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.state.Plan.Operation == change.ChangeRuntime {
		return repository.preparePostgresReplicationServingReceipt(ctx, ref, revision, loaded, request, at)
	}
	cutover, plan := loaded.state.Cutover, loaded.state.Plan
	if (plan.Mode != change.Direct && plan.Mode != change.Managed) || !plan.Operation.ReplacesFromRecoveryPoint() ||
		len(cutover.Receipts) < 5 ||
		cutover.Receipts[4].Effect.Step != change.SwitchEndpoint {
		return zero, conflict("PostgreSQL serving verification requires the admitted consumer endpoint")
	}
	key := postgresServingKey(ref.WorkID)
	witness := storedPostgresServing{
		AttemptID:     ref.AttemptID,
		GrantRevision: request.GrantRevision,
		Observation:   request.Observation,
	}
	if len(cutover.Receipts) == 6 {
		receipt := cutover.Receipts[5]
		saved, savedRevision, guards, err := readPostgresRestoreEvidence[storedPostgresServing](
			ctx,
			repository,
			ref,
			revision,
			receipt,
			key,
			postgresServingKind,
		)
		if err != nil {
			return zero, err
		}
		if saved != witness || receipt.Effect.Step != change.VerifyServing {
			return zero, conflict("PostgreSQL serving replay differs from the original healthy observation")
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
			return zero, conflict("PostgreSQL serving proof was not committed with its native receipt")
		}
		var inputs InstanceInputs
		var inputsGuards []keyvalue.Condition
		if plan.Mode == change.Managed {
			inputs, inputsGuards, err = repository.readManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
		} else {
			var inputGuard keyvalue.Condition
			inputs, inputGuard, err = repository.readInstanceInputs(ctx, ref, revision, loaded)
			inputsGuards = []keyvalue.Condition{inputGuard}
		}
		if err != nil {
			return zero, err
		}
		defer clearInterruptedPostgresServingInputs(inputs)
		access, err := repository.postgresServingConsumerAccess(
			ctx,
			ref,
			revision,
			loaded,
			inputs,
			witness,
			receipt.Effect.After,
			savedRevision,
		)
		if err != nil {
			return zero, err
		}
		prepared.Change.Conditions, err = JoinPostgresCredentialReadConditions(prepared.Change.Conditions, guards,
			inputsGuards, access)
		if err != nil {
			return zero, err
		}
		return PreparedPostgresServingReceipt{PreparedReceipt: prepared, Receipt: receipt}, nil
	}
	pending := cutover.Pending
	if pending == nil || pending.Step != change.VerifyServing || pending.After != cutover.Receipts[4].Proof ||
		loaded.stateRevision != request.GrantRevision || loaded.view.Checkpoint.Record == nil ||
		request.Observation.ObservedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		request.Observation.ObservedAt.After(
			at,
		) || !request.Observation.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, conflict("PostgreSQL serving observation differs from its pending grant or observation window")
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, pending.Sequence, at)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(grant.Inputs)
	if grant.ReplayRevision != request.GrantRevision || grant.Effect != *pending {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, conflict("PostgreSQL serving observation requires its original committed grant")
	}
	access, err := repository.postgresServingConsumerAccess(
		ctx,
		ref,
		revision,
		loaded,
		grant.Inputs,
		witness,
		pending.After,
		0,
	)
	if err != nil {
		return zero, err
	}
	endpoint, endpointGuards, err := repository.ReadVerifiedPostgresEndpoint(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if endpoint != request.Observation.Candidate || request.Observation.ObservedAt.Before(endpoint.StartedAt) {
		return zero, conflict("PostgreSQL serving observation differs from the committed candidate endpoint")
	}
	raw, err := environmentprojection.EncodeBackingPostgresRestoreWitness(witness)
	if err != nil {
		return zero, err
	}
	receipt := change.Receipt{
		Effect:                grant.Effect,
		Observed:              grant.Effect.Target,
		Proof:                 evidence(raw, grant.Effect.Plan),
		ObservedEndpointEpoch: grant.Effect.EndpointEpoch,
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
	proof := workqueue.Change{Conditions: append(append(endpointGuards, keyvalue.Condition{Key: key}), access...),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}
	joined, err := workqueue.JoinChanges(prepared.Change, grant.Change, proof)
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change = joined
	return PreparedPostgresServingReceipt{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func (repository *Repository) readVerifiedPostgresServing(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (
	storedPostgresServing, change.Receipt, []keyvalue.Condition, error,
) {
	var zero storedPostgresServing
	cutover := loaded.state.Cutover
	if cutover.Pending != nil || len(cutover.Receipts) != 6 || cutover.Receipts[5].Effect.Step != change.VerifyServing {
		return zero, change.Receipt{}, nil, conflict("PostgreSQL publication requires a committed serving verification")
	}
	receipt := cutover.Receipts[5]
	saved, receiptRevision, guards, err := readPostgresRestoreEvidence[storedPostgresServing](
		ctx,
		repository,
		ref,
		revision,
		receipt,
		postgresServingKey(ref.WorkID),
		postgresServingKind,
	)
	if err != nil {
		return zero, change.Receipt{}, nil, err
	}
	if saved.AttemptID != ref.AttemptID || saved.GrantRevision <= 0 || saved.Observation.Validate() != nil ||
		receiptRevision != loaded.stateRevision {
		return zero, change.Receipt{}, nil, conflict(
			"PostgreSQL serving witness differs from the terminal native state",
		)
	}
	return saved, receipt, guards, nil
}
