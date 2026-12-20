package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const mysqlDirectEndpointKind = "backing-change-mysql-direct-endpoint"

type MySQLDirectEndpointRequest struct {
	Grant         change.Effect                `json:"grant"`
	GrantRevision int64                        `json:"grant_revision"`
	ObservedAt    time.Time                    `json:"observed_at"`
	StableAlias   string                       `json:"stable_alias"`
	Started       MySQLCandidateEnabledRequest `json:"started"`
}

type PreparedMySQLDirectEndpoint struct {
	PreparedReceipt
	Receipt change.Receipt
}

type storedMySQLDirectEndpoint struct {
	Attempt      AttemptRef                 `json:"attempt"`
	Request      MySQLDirectEndpointRequest `json:"request"`
	StartedProof workexecution.Input        `json:"started_proof"`
	Recovery     []byte                     `json:"recovery,omitempty"`
}

func mysqlDirectEndpointKey(workID string) string { return StateKey(workID) + "/mysql-direct-endpoint" }

// PrepareMySQLDirectEndpointGrant requires an already committed MySQL start
// and its immutable dispatch. The caller publishes with live session guards.
func (repository *Repository) PrepareMySQLDirectEndpointGrant(ctx context.Context, ref AttemptRef, revision int64,
	at time.Time,
) (PreparedInstanceGrant, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PreparedInstanceGrant{}, err
	}
	started, err := repository.readMySQLCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil {
		return PreparedInstanceGrant{}, err
	}
	return repository.prepareMySQLDirectEndpointGrant(ctx, ref, revision, loaded, started, at)
}

func (repository *Repository) prepareMySQLDirectEndpointGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	started MySQLCandidateEnabledEvidence,
	at time.Time,
) (PreparedInstanceGrant, error) {
	var zero PreparedInstanceGrant
	cutover := loaded.state.Cutover
	if len(cutover.Receipts) != 4 ||
		cutover.Pending != nil && (cutover.Pending.Step != change.SwitchEndpoint || cutover.Pending.Sequence != 5) {
		return zero, invalidMySQLDirectEndpoint()
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, 5, at)
	if err != nil {
		return zero, err
	}
	if grant.Effect.Step != change.SwitchEndpoint || grant.Effect.Sequence != 5 ||
		grant.Effect.After != started.Receipt.Proof ||
		grant.Effect.Target != started.Receipt.Observed ||
		grant.Effect.EndpointEpoch != 0 ||
		grant.ReplayRevision > 0 && grant.ReplayRevision <= started.Revision {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, invalidMySQLDirectEndpoint()
	}
	grant.Change.Conditions, err = keyvalue.MergeExactGuards(grant.Change.Conditions, started.Conditions)
	if err != nil {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, err
	}
	return grant, nil
}

// PrepareMySQLDirectEndpoint verifies a fresh read of the already-bound
// Direct endpoint and commits it with SwitchEndpoint. No route is written.
func (repository *Repository) PrepareMySQLDirectEndpoint(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLDirectEndpointRequest, at time.Time,
) (PreparedMySQLDirectEndpoint, error) {
	var zero PreparedMySQLDirectEndpoint
	request.ObservedAt = request.ObservedAt.UTC()
	request.Started.Started.StartedAt, request.Started.ObservedAt = request.Started.Started.StartedAt.UTC(), request.Started.ObservedAt.UTC()
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	started, err := repository.readMySQLCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if request.ObservedAt.After(at) || !request.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) ||
		!matchesMySQLDirectEndpointRequest(request, loaded.state.Plan, started) {
		return zero, invalidMySQLDirectEndpoint()
	}
	record := storedMySQLDirectEndpoint{Attempt: ref, Request: request, StartedProof: started.Receipt.Proof}
	if len(loaded.state.Cutover.Receipts) > 4 {
		return repository.replayMySQLDirectEndpoint(
			ctx,
			ref,
			revision,
			record,
			loaded.state.Cutover.Receipts[4],
			started.Conditions,
			at,
		)
	}
	checkpoint := loaded.view.Checkpoint
	if loaded.state.Cutover.Pending == nil || loaded.stateRevision != request.GrantRevision ||
		checkpoint.Record == nil ||
		checkpoint.Record.Sequence != 9 ||
		request.ObservedAt.Before(checkpoint.Record.RecordedAt) {
		return zero, invalidMySQLDirectEndpoint()
	}
	grant, err := repository.prepareMySQLDirectEndpointGrant(ctx, ref, revision, loaded, started, at)
	if err != nil {
		return zero, err
	}
	if grant.ReplayRevision != request.GrantRevision || grant.Effect != request.Grant ||
		len(grant.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, invalidMySQLDirectEndpoint()
	}
	return repository.prepareMySQLDirectEndpointWitness(ctx, ref, revision, record, grant, at)
}

func matchesMySQLDirectEndpointRequest(
	request MySQLDirectEndpointRequest,
	plan change.Plan,
	started MySQLCandidateEnabledEvidence,
) bool {
	return request.GrantRevision > started.Revision && request.Grant.Step == change.SwitchEndpoint &&
		request.Grant.Sequence == 5 && request.Grant.Plan == started.Receipt.Effect.Plan && request.Grant.After == started.Receipt.Proof &&
		request.Grant.Target == started.Receipt.Observed && request.Grant.EndpointEpoch == 0 &&
		request.Grant.FinalCommit == (workexecution.Input{}) && request.Grant.CandidateInput == (workexecution.Input{}) &&
		request.StableAlias == backingendpoint.New(plan.Service) && request.Started == started.Request &&
		!request.ObservedAt.IsZero() && !request.ObservedAt.Before(started.Request.ObservedAt)
}

func (repository *Repository) prepareMySQLDirectEndpointWitness(ctx context.Context, ref AttemptRef, revision int64,
	record storedMySQLDirectEndpoint, grant PreparedInstanceGrant, at time.Time,
) (PreparedMySQLDirectEndpoint, error) {
	var zero PreparedMySQLDirectEndpoint
	raw, err := encode(mysqlDirectEndpointKind, record)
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
		Report{Receipt: receipt, GrantRevision: grant.ReplayRevision},
		at,
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	key := mysqlDirectEndpointKey(ref.WorkID)
	witness := workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}
	joined, err := workqueue.JoinChanges(prepared.Change, grant.Change, witness)
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change = joined
	return PreparedMySQLDirectEndpoint{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func (repository *Repository) replayMySQLDirectEndpoint(ctx context.Context, ref AttemptRef, revision int64,
	expected storedMySQLDirectEndpoint, receipt change.Receipt, startedGuards []keyvalue.Condition, at time.Time,
) (PreparedMySQLDirectEndpoint, error) {
	var zero PreparedMySQLDirectEndpoint
	saved, recorded, guards, err := readMySQLCommittedReceipt[storedMySQLDirectEndpoint](ctx, repository, ref, revision,
		receipt, mysqlDirectEndpointKey(ref.WorkID), mysqlDirectEndpointKind)
	if err != nil {
		return zero, err
	}
	if saved.Attempt != expected.Attempt || saved.Request != expected.Request ||
		saved.StartedProof != expected.StartedProof ||
		len(saved.Recovery) != 0 ||
		receipt.Effect != expected.Request.Grant ||
		expected.Request.GrantRevision != guards[2].ModRevision {
		return zero, invalidMySQLDirectEndpoint()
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
		return zero, invalidMySQLDirectEndpoint()
	}
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(
		prepared.Change.Conditions,
		append(guards, startedGuards...),
	)
	if err != nil {
		return zero, err
	}
	return PreparedMySQLDirectEndpoint{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func invalidMySQLDirectEndpoint() error {
	return conflict(
		"MySQL Direct endpoint requires a new observation of the exact committed candidate and stable alias",
	)
}
