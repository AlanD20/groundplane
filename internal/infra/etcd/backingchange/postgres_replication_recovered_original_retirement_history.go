package backingchange

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) readRecoveredPostgresRetirementVerifiedServing(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	at time.Time,
) (executionplan.PostgresServingObservation, int64, []keyvalue.Condition, error) {
	var zero executionplan.PostgresServingObservation
	revision := loaded.view.Work.ReadRevision
	key := postgresReplicationServingRecoveryKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		recovered, _, recorded, guards, err := repository.readRecoveredPostgresReplicationVerifiedServing(
			ctx,
			ref,
			loaded,
			at,
		)
		return recovered.Report.Observation, recorded, guards, err
	}
	final, endpoint := loaded.state.Cutover.Receipts[5], loaded.state.Cutover.Receipts[4]
	witness, servedAt, guards, err := readPostgresRestoreEvidence[storedPostgresReplicationServing](
		ctx,
		repository,
		ref,
		revision,
		final,
		postgresReplicationVerifiedServingKey(ref.WorkID),
		postgresReplicationVerifiedServingKind,
	)
	if err != nil {
		return zero, 0, nil, err
	}
	observed := witness.Request.Observation
	if witness.Attempt != ref || servedAt != loaded.stateRevision || observed.Validate() != nil ||
		!observed.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) || observed.ObservedAt.After(at) ||
		witness.AccessProofRevision >= servedAt ||
		!slices.Contains(
			guards,
			keyvalue.Condition{Key: GrantKey(ref.WorkID, 6), ModRevision: witness.Request.GrantRevision},
		) {
		return zero, 0, nil, invalidPostgresReplicationOriginalRetirement()
	}
	started, endpointGuards, err := repository.readPostgresReplicationServingEndpoint(ctx, ref, revision, loaded, at)
	if err != nil || started != observed.Candidate || final.Effect.After != endpoint.Proof {
		return zero, 0, nil, invalidPostgresReplicationOriginalRetirement()
	}
	consumers, closure, err := repository.readPostgresReplicationConsumerAccess(ctx, ref, revision, loaded)
	if err != nil {
		return zero, 0, nil, err
	}
	access, err := repository.readPostgresCandidateAccess(ctx, loaded.state.Plan, consumers, revision)
	if err != nil {
		return zero, 0, nil, err
	}
	defer access.Clear()
	probe := postgrescandidateaccess.ServingRequest{GrantRevision: witness.Request.GrantRevision,
		EndpointProof: endpoint.Proof, Observation: observed}
	proof, accessGuards, err := repository.readPostgresReplicationServingAccessProof(
		ctx,
		ref,
		revision,
		loaded,
		access,
		probe,
	)
	if err != nil || proof != witness.AccessProofRevision {
		return zero, 0, nil, invalidPostgresReplicationOriginalRetirement()
	}
	joined, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		guards, endpointGuards, accessGuards, []keyvalue.Condition{closure, {Key: key}})
	return observed, servedAt, joined, err
}

type storedPostgresReplicationRetirementRecovery struct {
	Actor            workexecution.Identity `json:"actor"`
	ExecutorRevision int64                  `json:"executor_revision"`
	ScopeSHA256      string                 `json:"scope_sha256"`
}

func (saved *storedPostgresReplicationRetirementRecovery) valid(ref AttemptRef, loaded snapshot, recorded int64) bool {
	return saved != nil && validBridgeRetirementActor(ref.Executor, saved.Actor, saved.Actor) &&
		saved.ExecutorRevision > 0 && saved.ExecutorRevision < recorded && saved.ExecutorRevision <= loaded.view.ExecutorRevision &&
		validPostgresReplicationProtectedSetupDigest(saved.ScopeSHA256)
}

func (repository *Repository) readRecoveredPostgresRetirementGrant(ctx context.Context, ref AttemptRef, loaded snapshot,
	basis executionplan.PostgresReplicationOriginalRetirementBasis, guards []keyvalue.Condition, at time.Time,
) (PreparedPostgresReplicationOriginalRetirement, error) {
	var zero PreparedPostgresReplicationOriginalRetirement
	key, revision := postgresReplicationOriginalRetirementKey(ref.WorkID), loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards, err = joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		guards, []keyvalue.Condition{{Key: key, ModRevision: rollbackOptionalRevision(rows[0])}})
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationOriginalRetirement{Change: workqueue.Change{Conditions: guards}}
	if rows[0] == nil {
		result.Absent = true
		return result, nil
	}
	recorded, err := decode[storedPostgresReplicationOriginalRetirement](
		postgresReplicationOriginalRetirementKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || recorded.Attempt != ref || recorded.Basis != basis ||
		recorded.AdmittedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		!validHistoricalPostgresRetirementWindow(recorded, ref, loaded, rows[0].ModRevision, at) {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	grant := executionplan.PostgresReplicationOriginalRetirementGrant{Basis: basis, Revision: rows[0].ModRevision,
		AdmittedAt: recorded.AdmittedAt, ExpiresAt: recorded.ExpiresAt, Replay: true}
	if grant.Validate() != nil {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	result.Grant, result.ReplayRevision = grant, grant.Revision
	return result, nil
}

func validHistoricalPostgresRetirementWindow(saved storedPostgresReplicationOriginalRetirement, ref AttemptRef,
	loaded snapshot, revision int64, at time.Time,
) bool {
	if saved.Recovery == nil {
		return validPostgresReplicationInterruptedWindow(saved.AdmittedAt, saved.ExpiresAt, loaded, at)
	}
	return saved.Recovery.valid(ref, loaded, revision) &&
		validRecoveredPostgresRetirementTiming(saved.AdmittedAt, saved.ExpiresAt, loaded, at)
}
