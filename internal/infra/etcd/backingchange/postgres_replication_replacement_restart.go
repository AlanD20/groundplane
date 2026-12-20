package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresReplicationReplacementRestartKind   = "postgres-replication-replacement-restart"
	postgresReplicationReplacementRestartedKind = "postgres-replication-replacement-restarted"
)

type storedPostgresReplicationReplacementRestart struct {
	Attempt      AttemptRef                                   `json:"attempt"`
	RetiredProof workexecution.Input                          `json:"retired_proof"`
	RetiredRev   int64                                        `json:"retired_revision"`
	Policy       change.RestartPolicy                         `json:"policy"`
	AdmittedAt   time.Time                                    `json:"admitted_at"`
	ExpiresAt    time.Time                                    `json:"expires_at"`
	Recovery     *storedPostgresReplicationRetirementRecovery `json:"recovery,omitempty"`
}

type storedPostgresReplicationReplacementRestarted struct {
	Attempt     AttemptRef                                            `json:"attempt"`
	Observation executionplan.PostgresReplicationReplacementRestarted `json:"observation"`
	RecordedAt  time.Time                                             `json:"recorded_at"`
	Recovery    *storedPostgresReplicationRetirementRecovery          `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationReplacementRestart struct {
	Change         workqueue.Change
	Grant          executionplan.PostgresReplicationReplacementRestartGrant
	ReplayRevision int64
	Absent         bool
}

type PreparedPostgresReplicationReplacementRestarted struct {
	PreparedReceipt
	Grant       executionplan.PostgresReplicationReplacementRestartGrant
	Observation executionplan.PostgresReplicationReplacementRestarted
	Evidence    workexecution.Input
}

func postgresReplicationReplacementRestartKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-replacement-restart"
}

func postgresReplicationReplacementRestartedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-replacement-restarted"
}

// PreparePostgresReplicationReplacementRestart permits changing the verified
// replacement policy only after the original's stop and disabled policy commit.
func (repository *Repository) PreparePostgresReplicationReplacementRestart(
	ctx context.Context,
	ref AttemptRef,
	revision,
	servingRevision, retirementRevision, originalRetiredRevision int64,
	lookup bool,
	at time.Time,
) (PreparedPostgresReplicationReplacementRestart, error) {
	var zero PreparedPostgresReplicationReplacementRestart
	if !recordcodec.IsCanonicalUTC(at) || originalRetiredRevision <= retirementRevision {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	retired, err := repository.PreparePostgresReplicationOriginalRetired(
		ctx,
		ref,
		revision,
		servingRevision,
		retirementRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if retired.ReplayRevision != originalRetiredRevision || len(retired.Change.Mutations) != 0 {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	state, err := repository.readPostgresReplicationReplacementRestart(ctx, ref, loaded, retired, at)
	if err != nil || !state.Absent || lookup {
		return state, err
	}
	task, attempt := loaded.view.Work.Task.Task, loaded.view.Attempt.Attempt
	expires := minPostgresRetirementDeadline(
		at.Add(executionplan.PostgresReplicationReplacementRestartWindow),
		task.Deadline,
		attempt.Deadline,
	)
	if task.Stop != nil || loaded.view.Work.Item.Item.ForwardRevoked || !expires.After(at) {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	hostFence := workqueue.HostForwardFenceKey(ref.Executor.HostID)
	rows, err := repository.readExact(ctx, revision, hostFence)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	guards, err := JoinPostgresCredentialReadConditions(state.Change.Conditions, []keyvalue.Condition{{Key: hostFence}})
	if err != nil || len(guards)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	grant := state.Grant
	grant.AdmittedAt, grant.ExpiresAt = at, expires
	raw, err := encode(postgresReplicationReplacementRestartKind, storedPostgresReplicationReplacementRestart{
		Attempt: ref, RetiredProof: grant.OriginalRetiredProof, RetiredRev: grant.OriginalRetiredRevision,
		Policy: grant.Policy, AdmittedAt: at, ExpiresAt: expires,
	})
	if err != nil {
		return zero, err
	}
	state.Change = workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationReplacementRestartKey(ref.WorkID), Value: raw,
	}}}
	state.Grant, state.Absent = grant, false
	return state, nil
}

func (repository *Repository) readPostgresReplicationReplacementRestart(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	retired PreparedPostgresReplicationOriginalRetired,
	at time.Time,
) (PreparedPostgresReplicationReplacementRestart, error) {
	var zero PreparedPostgresReplicationReplacementRestart
	key := postgresReplicationReplacementRestartKey(ref.WorkID)
	revision := loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards, err := postgresReplicationStandbyGuards(retired.Change.Conditions, key, rows[0])
	if err != nil {
		return zero, err
	}
	grant := executionplan.PostgresReplicationReplacementRestartGrant{
		OriginalGrant: retired.Grant, OriginalRetired: retired.Observation, OriginalRetiredProof: retired.Evidence,
		OriginalRetiredRevision: retired.ReplayRevision, Policy: change.RestartPolicy{Name: "unless-stopped"},
	}
	prepared := PreparedPostgresReplicationReplacementRestart{
		Change: workqueue.Change{Conditions: guards},
		Grant:  grant,
	}
	if rows[0] == nil {
		prepared.Absent = true
		return prepared, nil
	}
	saved, err := decode[storedPostgresReplicationReplacementRestart](
		postgresReplicationReplacementRestartKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || saved.Attempt != ref || saved.RetiredProof != grant.OriginalRetiredProof ||
		saved.RetiredRev != grant.OriginalRetiredRevision || saved.Policy != grant.Policy || saved.AdmittedAt.After(at) ||
		saved.ExpiresAt.After(
			loaded.view.Attempt.Attempt.Deadline,
		) || saved.ExpiresAt.After(loaded.view.Work.Task.Task.Deadline) {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	grant.Revision, grant.Replay, grant.AdmittedAt, grant.ExpiresAt = rows[0].ModRevision, true, saved.AdmittedAt, saved.ExpiresAt
	if grant.Validate() != nil {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	prepared.Grant, prepared.ReplayRevision = grant, grant.Revision
	return prepared, nil
}

// PreparePostgresReplicationReplacementRestarted seals the proven candidate
// policy. A lookup never admits a policy write or credits unrecorded results.
func (repository *Repository) PreparePostgresReplicationReplacementRestarted(
	ctx context.Context,
	ref AttemptRef,
	revision,
	servingRevision, retirementRevision, originalRetiredRevision, restartRevision int64,
	observation *executionplan.PostgresReplicationReplacementRestarted,
	at time.Time,
) (PreparedPostgresReplicationReplacementRestarted, error) {
	var zero PreparedPostgresReplicationReplacementRestarted
	admitted, err := repository.PreparePostgresReplicationReplacementRestart(ctx, ref, revision, servingRevision,
		retirementRevision, originalRetiredRevision, true, at)
	if err != nil {
		return zero, err
	}
	if restartRevision <= originalRetiredRevision || admitted.Absent || admitted.ReplayRevision != restartRevision {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	key := postgresReplicationReplacementRestartedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards, err := postgresReplicationStandbyGuards(admitted.Change.Conditions, key, rows[0])
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationReplacementRestarted{Grant: admitted.Grant,
		PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards}}}
	if rows[0] != nil {
		saved, err := decode[storedPostgresReplicationReplacementRestarted](
			postgresReplicationReplacementRestartedKind,
			rows[0],
			key,
			revision,
		)
		if err != nil || rows[0].Version != 1 || rows[0].ModRevision <= restartRevision || saved.Attempt != ref ||
			!recordcodec.IsCanonicalUTC(
				saved.RecordedAt,
			) || saved.RecordedAt.After(at) || saved.Observation.Serving.ObservedAt.After(saved.RecordedAt) ||
			observation != nil && *observation != saved.Observation {
			return zero, invalidPostgresReplicationReplacementRestart()
		}
		prepared.Observation, prepared.ReplayRevision = saved.Observation, rows[0].ModRevision
		prepared.Evidence, err = saved.Observation.Reference(admitted.Grant)
		return prepared, err
	}
	if observation == nil || observation.Serving.ObservedAt.After(at) || len(guards)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	proof, err := observation.Reference(admitted.Grant)
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresReplicationReplacementRestartedKind,
		storedPostgresReplicationReplacementRestarted{Attempt: ref, Observation: *observation, RecordedAt: at})
	if err != nil {
		return zero, err
	}
	prepared.Observation, prepared.Evidence = *observation, proof
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return prepared, nil
}

func invalidPostgresReplicationReplacementRestart() error {
	return conflict(
		"PostgreSQL replacement restart requires the exact verified primary and committed original retirement",
	)
}
