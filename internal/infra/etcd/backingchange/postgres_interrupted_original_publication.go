package backingchange

import (
	"bytes"
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresOriginalRecoveryPublicationKind = "postgres-interrupted-restore-original-publication"

func postgresOriginalRecoveryPublicationKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-original-recovery/" + ref.AttemptID + "/published"
}

type storedPostgresOriginalRestoral struct {
	Attempt         AttemptRef            `json:"attempt"`
	Plan            workexecution.Input   `json:"plan"`
	RetiredRevision int64                 `json:"retired_revision"`
	RunningRevision int64                 `json:"running_revision"`
	PolicyRevision  int64                 `json:"policy_revision,omitempty"`
	EnableRevision  int64                 `json:"enable_revision"`
	Outcome         workexecution.Outcome `json:"outcome"`
	RecordedAt      time.Time             `json:"recorded_at"`
}

// PrepareInterruptedPostgresOriginalRestoral adopts the new process identity
// of the exact old applied configuration, keeping the desired head and its
// volume unchanged. The interrupted restore settles unsuccessfully with
// effects accounted. Join current authenticated session guards before commit.
func (repository *Repository) PrepareInterruptedPostgresOriginalRestoral(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	runningRevision int64,
	at time.Time,
) (PreparedPostgresOriginalRecoveryInspection, error) {
	var zero PreparedPostgresOriginalRecoveryInspection
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.view.Attempt.Attempt.FinishedAt != nil {
		saved, guards, err := repository.readOriginalRecoveryRestoralResult(
			ctx,
			loaded.view.Work,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil || saved.RunningRevision != runningRevision {
			return zero, conflict("PostgreSQL original restoral replay differs from terminal authority")
		}
		if replacement.Validate() != nil || replacement.Executor != workexecution.Agent ||
			replacement.HostID != ref.Executor.HostID ||
			replacement.Generation <= ref.Executor.Generation ||
			loaded.view.ExecutorRevision <= 0 {
			return zero, conflict("PostgreSQL original restoral replay requires the current same-Host Agent")
		}
		executorKey := workqueue.ExecutorKey(replacement)
		rows, err := repository.readExact(ctx, revision, executorKey)
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearValues(rows)
		if _, err := openPostgresCleanupExecutor(rows[0], executorKey, loaded.view.ExecutorRevision, replacement); err != nil {
			return zero, err
		}
		guards = append(
			append(loaded.guards(ref), guards...),
			keyvalue.Condition{Key: executorKey, ModRevision: loaded.view.ExecutorRevision},
		)
		return PreparedPostgresOriginalRecoveryInspection{ReplayRevision: loaded.view.Attempt.Revision,
			Change: workqueue.Change{Conditions: guards}}, nil
	}
	delivery, err := repository.ReadInterruptedPostgresOriginalRestart(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clear(delivery.OriginalArtifact)
	defer clearInterruptedPostgresServingInputs(delivery.Inputs)
	scope := delivery.InterruptedPostgresOriginalRecoveryScope
	running, savedRevision, guards, err := repository.readOriginalRecoveryRunning(ctx, ref, revision, scope)
	if err != nil {
		return zero, err
	}
	if savedRevision != runningRevision || delivery.Issued == nil || at.Before(running.RecordedAt) {
		return zero, conflict("PostgreSQL original restoral requires its exact acknowledged running result")
	}
	policyRevision, policyGuards, err := repository.readOriginalRecoveryFinalPolicy(
		ctx,
		ref,
		revision,
		scope,
		running,
		runningRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	guards, err = JoinPostgresCredentialReadConditions(guards, delivery.Conditions, policyGuards)
	if err != nil {
		return zero, err
	}
	return repository.prepareOriginalRestoralPublication(
		ctx,
		ref,
		loaded,
		scope,
		running,
		runningRevision,
		policyRevision,
		guards,
		at,
	)
}

func (repository *Repository) prepareOriginalRestoralPublication(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	scope InterruptedPostgresOriginalRecoveryScope,
	running storedPostgresOriginalRunning,
	runningRevision, policyRevision int64,
	guards []keyvalue.Condition,
	at time.Time,
) (PreparedPostgresOriginalRecoveryInspection, error) {
	var zero PreparedPostgresOriginalRecoveryInspection
	completion, err := repository.work.ReadBackingOriginalRecoveryAt(ctx, loaded.view, scope.EnableGrantRevision)
	if err != nil {
		return zero, err
	}
	revision := loaded.view.Work.ReadRevision
	runtimeKey, proofKey := backingpostgresruntime.Key(
		scope.Plan.Environment,
		scope.Plan.Service,
	), postgresOriginalRecoveryPublicationKey(
		ref,
	)
	_, sourceDigest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		scope.Plan.RecoveryPoint,
	)
	if err != nil {
		return zero, err
	}
	sourceKey, initialGrantKey := instanceRestoreSourceIndexKey(sourceDigest), GrantKey(ref.WorkID, 1)
	rows, err := repository.readExact(ctx, revision, runtimeKey, proofKey, sourceKey, initialGrantKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	source, err := decodeInstanceRestoreSourceIndex(rows[2], sourceKey, revision, sourceDigest)
	if err != nil || rows[0] == nil || rows[0].ModRevision != scope.Original.ServingRevision || rows[1] != nil ||
		rows[3] == nil ||
		rows[2].ModRevision != rows[3].ModRevision ||
		source.Attempt != ref ||
		source.Plan != scope.Forward.Input {
		return zero, conflict("PostgreSQL original restoral lost its current applied artifact or source ownership")
	}
	current, err := backingpostgresruntime.Decode(rows[0].Value)
	if err != nil {
		return zero, err
	}
	defer clear(current.Artifact)
	outcome := workexecution.Failed
	if loaded.view.Work.Task.Task.Stop != nil {
		outcome = loaded.view.Work.Task.Task.Stop.Outcome
	} else if loaded.view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	proof, err := encode(
		postgresOriginalRecoveryPublicationKind,
		storedPostgresOriginalRestoral{Attempt: ref, Plan: scope.Forward.Input,
			RetiredRevision: running.Report.RetiredRevision, RunningRevision: runningRevision, PolicyRevision: policyRevision,
			EnableRevision: scope.EnableGrantRevision, Outcome: outcome, RecordedAt: at.UTC()},
	)
	if err != nil {
		return zero, err
	}
	defer clear(proof)
	completion.At = at.UTC()
	completion.Result = workexecution.Completion{
		Outcome:        outcome,
		Evidence:       evidence(proof, scope.Forward.Input),
		EffectsSettled: true,
	}
	_, terminal, err := workexecution.Finish(
		loaded.view.Work.Item.Item,
		loaded.view.Attempt.Attempt,
		completion.Result,
		completion.At,
	)
	if err != nil {
		return zero, err
	}
	current.Restoral = &backingpostgresruntime.Restoral{
		Attempt:             terminal,
		Predecessor:         scope.Original,
		Original:            running.Report.Original,
		StableAlias:         running.Report.StableAlias,
		NetworkName:         running.Report.NetworkName,
		ServerVersion:       running.Report.ServerVersion,
		PostmasterStartedAt: running.Report.PostmasterStartedAt,
		ObservedAt:          running.Report.ObservedAt,
		RunningRevision:     runningRevision,
		PolicyRevision:      policyRevision,
	}
	encoded, err := backingpostgresruntime.Encode(current)
	if err != nil {
		return zero, err
	}
	defer clear(encoded)
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	locks, err := repository.prepareLockRelease(ctx, loaded, nil, ref)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	guards = append(
		guards,
		keyvalue.Condition{Key: runtimeKey, ModRevision: rows[0].ModRevision},
		keyvalue.Condition{Key: proofKey},
		keyvalue.Condition{
			Key:         sourceKey,
			ModRevision: rows[2].ModRevision,
		},
		keyvalue.Condition{Key: initialGrantKey, ModRevision: rows[3].ModRevision},
	)
	joined, err := workqueue.JoinChanges(
		settled,
		locks,
		workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
			{
				Type:  keyvalue.MutationPut,
				Key:   runtimeKey,
				Value: encoded,
			}, {Type: keyvalue.MutationPut, Key: proofKey, Value: proof},
			{Type: keyvalue.MutationDelete, Key: sourceKey},
		}},
	)
	if err != nil {
		return zero, err
	}
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(joined.Conditions, joined.Mutations); err != nil {
		return zero, err
	}
	for i := range joined.Mutations {
		joined.Mutations[i].Value = bytes.Clone(joined.Mutations[i].Value)
	}
	return PreparedPostgresOriginalRecoveryInspection{Change: joined}, nil
}
