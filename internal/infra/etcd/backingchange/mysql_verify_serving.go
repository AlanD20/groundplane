package backingchange

import (
	"context"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const mysqlVerifyServingKind = environmentprojection.BackingMySQLRestoreWitnessKind

type MySQLVerifyServingRequest = environmentprojection.BackingMySQLServingRequest

type PreparedMySQLVerifyServing struct {
	PreparedReceipt
	Receipt change.Receipt
}

type storedMySQLVerifyServing = environmentprojection.BackingMySQLRestoreWitness

func mysqlVerifyServingKey(workID string) string { return StateKey(workID) + "/mysql-verify-serving" }

// PrepareMySQLVerifyServingGrant binds the read-only SQL check to the
// committed Direct endpoint and the reviewed source and consumer closure.
func (repository *Repository) PrepareMySQLVerifyServingGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	at time.Time,
) (PreparedInstanceGrant, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PreparedInstanceGrant{}, err
	}
	endpoint, err := repository.readMySQLDirectEndpoint(ctx, ref, revision, loaded)
	if err != nil {
		return PreparedInstanceGrant{}, err
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, 6, at)
	if err != nil {
		return PreparedInstanceGrant{}, err
	}
	if !matchesMySQLVerifyServingEffect(grant.Effect, endpoint.Receipt) ||
		grant.ReplayRevision > 0 && grant.ReplayRevision <= endpoint.Revision {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return PreparedInstanceGrant{}, invalidMySQLVerifyServing()
	}
	grant.Change.Conditions, err = keyvalue.MergeExactGuards(grant.Change.Conditions, endpoint.Conditions)
	if err == nil && len(grant.Inputs.Access) != 0 {
		candidate, candidateErr := repository.ReadMySQLCommittedCandidateAccess(ctx, ref, revision, at)
		switch {
		case candidateErr != nil:
			err = candidateErr
		case candidate.Proof == nil || candidate.Revision <= 0 || candidate.Revision >= endpoint.Revision:
			err = invalidMySQLVerifyServing()
		default:
			grant.Change.Conditions, err = keyvalue.MergeExactGuards(grant.Change.Conditions, candidate.Conditions)
		}
	}
	if err != nil {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return PreparedInstanceGrant{}, err
	}
	return grant, nil
}

func matchesMySQLVerifyServingEffect(effect change.Effect, endpoint change.Receipt) bool {
	return effect.Sequence == 6 && effect.Step == change.VerifyServing && effect.Plan == endpoint.Effect.Plan &&
		effect.After == endpoint.Proof && effect.Target == endpoint.Observed && effect.EndpointEpoch == 0 &&
		effect.FinalCommit == (workexecution.Input{}) && effect.CandidateInput == (workexecution.Input{})
}

// PrepareMySQLVerifyServing commits an authenticated SQL observation and its
// immutable witness together. Exact replay only reads the committed record.
func (repository *Repository) PrepareMySQLVerifyServing(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLVerifyServingRequest, at time.Time,
) (PreparedMySQLVerifyServing, error) {
	var zero PreparedMySQLVerifyServing
	request.ObservedAt = request.ObservedAt.UTC()
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	endpoint, err := repository.readMySQLDirectEndpoint(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	if !validMySQLServingRequest(request, loaded.state.Plan, endpoint, loaded.view.Attempt.Attempt.Deadline, at) {
		return zero, invalidMySQLVerifyServing()
	}
	priorGuards, err := keyvalue.MergeExactGuards(endpoint.Conditions, []keyvalue.Condition{inputGuard})
	if err != nil {
		return zero, err
	}
	proof, err := repository.readMySQLServingAccess(ctx, ref, revision, loaded, endpoint, inputs, request, at)
	if err != nil {
		return zero, err
	}
	defer proof.Clear()
	if proof.ProofRevision != request.AccessProofRevision || (proof.ProofRevision == 0) != (len(inputs.Access) == 0) ||
		proof.ProofRevision > 0 && request.ObservedAt.Before(proof.VerifiedAt) {
		return zero, invalidMySQLVerifyServing()
	}
	priorGuards, err = keyvalue.MergeExactGuards(priorGuards, proof.Conditions)
	if err != nil {
		return zero, err
	}
	record := storedMySQLVerifyServing{Attempt: environmentprojection.BackingMySQLRestoreAttempt(ref), Request: request}
	if len(loaded.state.Cutover.Receipts) == 6 {
		return repository.replayMySQLVerifyServing(
			ctx,
			ref,
			revision,
			record,
			loaded.state.Cutover.Receipts[5],
			priorGuards,
			at,
		)
	}
	checkpoint := loaded.view.Checkpoint
	if loaded.state.Cutover.Pending == nil || *loaded.state.Cutover.Pending != request.Grant ||
		loaded.stateRevision != request.GrantRevision || checkpoint.Record == nil ||
		checkpoint.Record.Sequence != 11 || request.ObservedAt.Before(checkpoint.Record.RecordedAt) {
		return zero, invalidMySQLVerifyServing()
	}
	return repository.prepareMySQLVerifyServingWitness(ctx, ref, revision, record, priorGuards, at)
}

func validMySQLServingRequest(request MySQLVerifyServingRequest, plan change.Plan, endpoint MySQLDirectEndpointEvidence,
	deadline, at time.Time,
) bool {
	return matchesMySQLVerifyServingEffect(request.Grant, endpoint.Receipt) &&
		request.GrantRevision > endpoint.Revision &&
		plan.RestoreArtifact != nil &&
		request.Source == *plan.RestoreArtifact &&
		request.Consumers == plan.Consumers &&
		!request.ObservedAt.Before(endpoint.Request.ObservedAt) &&
		!request.ObservedAt.After(at) &&
		request.ObservedAt.Before(deadline) &&
		request.ServerUUID == endpoint.Request.Started.Started.Prepared.Storage.ServerUUID &&
		request.ServerVersion == strings.TrimSpace(request.ServerVersion) &&
		mysql84protocol.ValidateObservedServerVersion(request.ServerVersion) == nil &&
		(request.AccessProofRevision == 0 || request.AccessProofRevision > request.GrantRevision)
}

func (repository *Repository) prepareMySQLVerifyServingWitness(ctx context.Context, ref AttemptRef, revision int64,
	record storedMySQLVerifyServing, priorGuards []keyvalue.Condition, at time.Time,
) (PreparedMySQLVerifyServing, error) {
	var zero PreparedMySQLVerifyServing
	raw, err := encode(mysqlVerifyServingKind, record)
	if err != nil {
		return zero, err
	}
	grant := record.Request.Grant
	receipt := change.Receipt{Effect: grant, Observed: grant.Target, Proof: evidence(raw, grant.Plan)}
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: record.Request.GrantRevision},
		at,
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	key := mysqlVerifyServingKey(ref.WorkID)
	witness := workqueue.Change{Conditions: append(priorGuards, keyvalue.Condition{Key: key}),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}
	joined, err := workqueue.JoinChanges(prepared.Change, witness)
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change = joined
	return PreparedMySQLVerifyServing{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func (repository *Repository) replayMySQLVerifyServing(ctx context.Context, ref AttemptRef, revision int64,
	expected storedMySQLVerifyServing, receipt change.Receipt, priorGuards []keyvalue.Condition, at time.Time,
) (PreparedMySQLVerifyServing, error) {
	var zero PreparedMySQLVerifyServing
	saved, recorded, guards, err := readMySQLCommittedReceipt[storedMySQLVerifyServing](ctx, repository, ref, revision,
		receipt, mysqlVerifyServingKey(ref.WorkID), mysqlVerifyServingKind)
	if err != nil {
		return zero, err
	}
	if saved != expected || receipt.Effect != expected.Request.Grant ||
		expected.Request.GrantRevision != guards[2].ModRevision {
		return zero, invalidMySQLVerifyServing()
	}
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: expected.Request.GrantRevision},
		at,
	)
	if err != nil {
		return zero, err
	}
	if prepared.ReplayRevision != recorded || len(prepared.Change.Mutations) != 0 {
		return zero, invalidMySQLVerifyServing()
	}
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(
		prepared.Change.Conditions,
		append(guards, priorGuards...),
	)
	if err != nil {
		return zero, err
	}
	return PreparedMySQLVerifyServing{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func invalidMySQLVerifyServing() error {
	return conflict(
		"MySQL serving verification requires the exact committed endpoint, reviewed inputs and authenticated primary",
	)
}
