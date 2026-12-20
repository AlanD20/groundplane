package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresReplicationOriginalRetirementKind = "postgres-replication-original-retirement"
	postgresReplicationOriginalRetiredKind    = "postgres-replication-original-retired"
)

type storedPostgresReplicationOriginalRetirement struct {
	Attempt    AttemptRef                                               `json:"attempt"`
	Basis      executionplan.PostgresReplicationOriginalRetirementBasis `json:"basis"`
	AdmittedAt time.Time                                                `json:"admitted_at"`
	ExpiresAt  time.Time                                                `json:"expires_at"`
	Recovery   *storedPostgresReplicationRetirementRecovery             `json:"recovery,omitempty"`
}

type storedPostgresReplicationOriginalRetired struct {
	Attempt     AttemptRef                                       `json:"attempt"`
	Observation executionplan.PostgresReplicationOriginalRetired `json:"observation"`
	RecordedAt  time.Time                                        `json:"recorded_at"`
	Recovery    *storedPostgresReplicationRetirementRecovery     `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationOriginalRetirement struct {
	Change         workqueue.Change
	Grant          executionplan.PostgresReplicationOriginalRetirementGrant
	ReplayRevision int64
	Absent         bool
}

type PreparedPostgresReplicationOriginalRetired struct {
	PreparedReceipt
	Grant       executionplan.PostgresReplicationOriginalRetirementGrant
	Observation executionplan.PostgresReplicationOriginalRetired
	Evidence    workexecution.Input
}

func postgresReplicationOriginalRetirementKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-original-retirement"
}

func postgresReplicationOriginalRetiredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-original-retired"
}

// PreparePostgresReplicationOriginalRetirement grants a single graceful stop
// of the exact isolated original after the replacement has been verified.
func (repository *Repository) PreparePostgresReplicationOriginalRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision, servingRevision int64,
	lookup bool,
	at time.Time,
) (PreparedPostgresReplicationOriginalRetirement, error) {
	var zero PreparedPostgresReplicationOriginalRetirement
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	basis, guards, err := repository.readPostgresReplicationOriginalRetirementBasis(ctx, ref, loaded, at)
	if err != nil {
		return zero, err
	}
	if servingRevision != basis.ServingRevision {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	state, err := repository.readPostgresReplicationOriginalRetirement(ctx, ref, loaded, basis, guards, at)
	if err != nil || !state.Absent || lookup {
		return state, err
	}
	task, item := loaded.view.Work.Task.Task, loaded.view.Work.Item.Item
	if task.Stop != nil || item.ForwardRevoked {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	expires := minPostgresRetirementDeadline(
		at.Add(executionplan.PostgresReplicationOriginalRetirementWindow),
		task.Deadline,
		loaded.view.Attempt.Attempt.Deadline,
	)
	if !expires.After(at) {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	hostFence := workqueue.HostForwardFenceKey(ref.Executor.HostID)
	rows, err := repository.readExact(ctx, revision, hostFence)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	raw, err := encode(postgresReplicationOriginalRetirementKind,
		storedPostgresReplicationOriginalRetirement{Attempt: ref, Basis: basis, AdmittedAt: at, ExpiresAt: expires})
	if err != nil {
		return zero, err
	}
	state.Change.Conditions = append(state.Change.Conditions, keyvalue.Condition{Key: hostFence})
	if len(state.Change.Conditions)+1 > keyvalue.MaximumOperations {
		clear(raw)
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	state.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationOriginalRetirementKey(ref.WorkID), Value: raw},
	}
	state.Grant, state.Absent = executionplan.PostgresReplicationOriginalRetirementGrant{
		Basis:      basis,
		AdmittedAt: at,
		ExpiresAt:  expires,
	}, false
	return state, nil
}

func (repository *Repository) readPostgresReplicationOriginalRetirement(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	basis executionplan.PostgresReplicationOriginalRetirementBasis,
	guards []keyvalue.Condition,
	at time.Time,
) (PreparedPostgresReplicationOriginalRetirement, error) {
	var zero PreparedPostgresReplicationOriginalRetirement
	key := postgresReplicationOriginalRetirementKey(ref.WorkID)
	revision := loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards, err = postgresReplicationStandbyGuards(guards, key, rows[0])
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationOriginalRetirement{Change: workqueue.Change{Conditions: guards}}
	if rows[0] == nil {
		prepared.Absent = true
		return prepared, nil
	}
	saved, err := decode[storedPostgresReplicationOriginalRetirement](
		postgresReplicationOriginalRetirementKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || saved.Attempt != ref || saved.Basis != basis ||
		saved.AdmittedAt.After(at) ||
		saved.AdmittedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		saved.ExpiresAt.After(loaded.view.Attempt.Attempt.Deadline) ||
		saved.ExpiresAt.After(loaded.view.Work.Task.Task.Deadline) {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	grant := executionplan.PostgresReplicationOriginalRetirementGrant{Basis: basis, Revision: rows[0].ModRevision,
		AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true}
	if grant.Validate() != nil {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	prepared.Grant, prepared.ReplayRevision = grant, grant.Revision
	return prepared, nil
}

// PreparePostgresReplicationOriginalRetired records the stopped original. A
// nil observation only reopens an already committed retirement receipt.
func (repository *Repository) PreparePostgresReplicationOriginalRetired(
	ctx context.Context,
	ref AttemptRef,
	revision, servingRevision, grantRevision int64,
	observation *executionplan.PostgresReplicationOriginalRetired,
	at time.Time,
) (PreparedPostgresReplicationOriginalRetired, error) {
	var zero PreparedPostgresReplicationOriginalRetired
	admitted, err := repository.PreparePostgresReplicationOriginalRetirement(
		ctx,
		ref,
		revision,
		servingRevision,
		true,
		at,
	)
	if err != nil {
		return zero, err
	}
	if grantRevision <= servingRevision || admitted.Absent || admitted.ReplayRevision != grantRevision {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	key := postgresReplicationOriginalRetiredKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards, err := postgresReplicationStandbyGuards(admitted.Change.Conditions, key, rows[0])
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationOriginalRetired{Grant: admitted.Grant,
		PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards}}}
	if rows[0] != nil {
		saved, err := decode[storedPostgresReplicationOriginalRetired](
			postgresReplicationOriginalRetiredKind,
			rows[0],
			key,
			revision,
		)
		if err != nil || rows[0].Version != 1 || rows[0].ModRevision <= grantRevision || saved.Attempt != ref ||
			!recordcodec.IsCanonicalUTC(saved.RecordedAt) || saved.RecordedAt.After(at) ||
			saved.Observation.ObservedAt.After(saved.RecordedAt) ||
			observation != nil && *observation != saved.Observation {
			return zero, invalidPostgresReplicationOriginalRetirement()
		}
		result.Observation, result.ReplayRevision = saved.Observation, rows[0].ModRevision
		result.Evidence, err = saved.Observation.Reference(admitted.Grant)
		return result, err
	}
	if observation == nil || observation.ObservedAt.After(at) {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	proof, err := observation.Reference(admitted.Grant)
	if err != nil {
		return zero, err
	}
	value, err := encode(postgresReplicationOriginalRetiredKind,
		storedPostgresReplicationOriginalRetired{Attempt: ref, Observation: *observation, RecordedAt: at})
	if err != nil {
		return zero, err
	}
	if len(guards)+1 > keyvalue.MaximumOperations {
		clear(value)
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	result.Observation, result.Evidence = *observation, proof
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}
	return result, nil
}

func (repository *Repository) readPostgresReplicationOriginalRetirementBasis(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	at time.Time,
) (executionplan.PostgresReplicationOriginalRetirementBasis, []keyvalue.Condition, error) {
	var zero executionplan.PostgresReplicationOriginalRetirementBasis
	view, cutover := loaded.view, loaded.state.Cutover
	revision := view.Work.ReadRevision
	checkpoint := view.Checkpoint.Record
	if loaded.state.Plan.Operation != change.ChangeRuntime || len(cutover.Receipts) != 6 || cutover.Pending != nil ||
		checkpoint == nil || checkpoint.Sequence != 12 || view.Checkpoint.Revision != loaded.stateRevision ||
		!recordcodec.IsCanonicalUTC(at) || at.Before(checkpoint.RecordedAt) || loaded.validateRunning(at) != nil {
		return zero, nil, invalidPostgresReplicationOriginalRetirement()
	}
	final := cutover.Receipts[5]
	saved, recorded, guards, err := readPostgresRestoreEvidence[storedPostgresReplicationServing](
		ctx,
		repository,
		ref,
		revision,
		final,
		postgresReplicationVerifiedServingKey(ref.WorkID),
		postgresReplicationVerifiedServingKind,
	)
	if err != nil {
		return zero, nil, err
	}
	if saved.Attempt != ref || recorded != loaded.stateRevision || saved.Request.Observation.Validate() != nil ||
		saved.AccessProofRevision >= recorded || final.Effect.Step != change.VerifyServing ||
		!slices.Contains(
			guards,
			keyvalue.Condition{Key: GrantKey(ref.WorkID, 6), ModRevision: saved.Request.GrantRevision},
		) {
		return zero, nil, invalidPostgresReplicationOriginalRetirement()
	}
	started, endpointGuards, err := repository.readPostgresReplicationServingEndpoint(ctx, ref, revision, loaded, at)
	if err != nil {
		return zero, nil, err
	}
	if started != saved.Request.Observation.Candidate {
		return zero, nil, invalidPostgresReplicationOriginalRetirement()
	}
	fenceRows, err := repository.readExact(ctx, revision, GrantKey(ref.WorkID, 2))
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(fenceRows)
	if fenceRows[0] == nil {
		return zero, nil, invalidPostgresReplicationOriginalRetirement()
	}
	fence, err := repository.readHistoricalPostgresReplicationWriterFenceObservation(
		ctx,
		ref,
		loaded,
		fenceRows[0].ModRevision,
		at,
	)
	if err != nil {
		return zero, nil, err
	}
	consumers, consumerGuard, err := repository.readPostgresReplicationConsumerAccess(ctx, ref, revision, loaded)
	if err != nil {
		return zero, nil, err
	}
	access, err := repository.readPostgresCandidateAccess(ctx, loaded.state.Plan, consumers, revision)
	if err != nil {
		return zero, nil, err
	}
	defer access.Clear()
	probe := postgrescandidateaccess.ServingRequest{GrantRevision: saved.Request.GrantRevision,
		EndpointProof: final.Effect.After, Observation: saved.Request.Observation}
	accessRevision, accessGuards, err := repository.readPostgresReplicationServingAccessProof(
		ctx,
		ref,
		revision,
		loaded,
		access,
		probe,
	)
	if err != nil || accessRevision != saved.AccessProofRevision {
		return zero, nil, invalidPostgresReplicationOriginalRetirement()
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, view)
	if err != nil {
		return zero, nil, err
	}
	guards, err = JoinPostgresCredentialReadConditions(
		loaded.guards(ref),
		guards,
		endpointGuards,
		fence.Change.Conditions,
		accessGuards,
		claims,
		[]keyvalue.Condition{
			consumerGuard,
			{Key: workqueue.ExecutorKey(ref.Executor), ModRevision: view.ExecutorRevision},
		},
	)
	if err != nil {
		return zero, nil, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, nil, err
	}
	basis := executionplan.PostgresReplicationOriginalRetirementBasis{
		ServingRevision: recorded,
		ServingProof:    final.Proof,
		Serving:         saved.Request.Observation,
		Fence:           fence.Observation,
	}
	if err := basis.Validate(); err != nil {
		return zero, nil, err
	}
	return basis, guards, nil
}

func minPostgresRetirementDeadline(window, task, attempt time.Time) time.Time {
	if task.Before(window) {
		window = task
	}
	if attempt.Before(window) {
		window = attempt
	}
	return window
}

func invalidPostgresReplicationOriginalRetirement() error {
	return conflict(
		"PostgreSQL original retirement requires a verified replacement and the exact isolated retained runtime",
	)
}
