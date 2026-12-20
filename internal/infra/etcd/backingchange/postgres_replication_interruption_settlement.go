package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func (repository *Repository) readPostgresReplicationInterruptedSettlement(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	at time.Time,
	result *PostgresReplicationInterruption,
) ([]keyvalue.Condition, error) {
	return repository.readPostgresReplicationSettlementHistory(ctx, ref, loaded, at, result, 0)
}

func (repository *Repository) readPostgresReplicationSettlementHistory(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	at time.Time,
	result *PostgresReplicationInterruption,
	publicationRevision int64,
) ([]keyvalue.Condition, error) {
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	keys := []string{postgresReplicationOriginalRetirementKey(workID), postgresReplicationOriginalRetiredKey(workID),
		postgresReplicationReplacementRestartKey(
			workID,
		), postgresReplicationReplacementRestartedKey(workID), postgresReplicationPublicationKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	conditions, present, err := postgresReplicationSettlementHistoryGuards(
		keys,
		rows,
		loaded.stateRevision,
		publicationRevision,
	)
	if err != nil {
		return nil, err
	}
	cutover := loaded.state.Cutover
	serving := cutover.Receipts[5]
	witness, servedAt, servingGuards, err := readPostgresRestoreEvidence[storedPostgresReplicationServing](
		ctx,
		repository,
		ref,
		revision,
		serving,
		postgresReplicationVerifiedServingKey(workID),
		postgresReplicationVerifiedServingKind,
	)
	if err != nil {
		return nil, err
	}
	generation, err := witness.Request.Observation.Candidate.Prepared.Generation()
	if err != nil || servedAt != loaded.stateRevision || witness.Attempt != ref ||
		witness.Request.Observation.Validate() != nil ||
		witness.AccessProofRevision >= servedAt ||
		generation != serving.Observed ||
		!slices.Contains(
			servingGuards,
			keyvalue.Condition{Key: GrantKey(workID, 6), ModRevision: witness.Request.GrantRevision},
		) {
		return nil, invalidPostgresReplicationInterruption()
	}
	result.Phase, result.ReceiptRevision, result.ReceiptProof = PostgresReplicationInterruptedRetireOriginal, servedAt, serving.Proof
	conditions, err = JoinPostgresCredentialReadConditions(conditions, servingGuards)
	if err != nil || present == 0 {
		return conditions, err
	}
	recorded, err := decode[storedPostgresReplicationOriginalRetirement](
		postgresReplicationOriginalRetirementKind,
		rows[0],
		keys[0],
		revision,
	)
	if err != nil || recorded.Attempt != ref || recorded.Basis.ServingRevision != servedAt ||
		recorded.Basis.ServingProof != serving.Proof || recorded.Basis.Serving != witness.Request.Observation ||
		recorded.AdmittedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		!validHistoricalPostgresRetirementWindow(recorded, ref, loaded, rows[0].ModRevision, at) {
		return nil, invalidPostgresReplicationInterruption()
	}
	fence, err := recorded.Basis.Fence.Reference()
	if err != nil || recorded.Basis.Fence.Intent.Effect != cutover.Receipts[1].Effect ||
		fence != cutover.Receipts[1].Proof {
		return nil, invalidPostgresReplicationInterruption()
	}
	retireGrant := executionplan.PostgresReplicationOriginalRetirementGrant{
		Basis:      recorded.Basis,
		Revision:   rows[0].ModRevision,
		AdmittedAt: recorded.AdmittedAt,
		ExpiresAt:  recorded.ExpiresAt,
		Replay:     true,
	}
	if retireGrant.Validate() != nil {
		return nil, invalidPostgresReplicationInterruption()
	}
	result.GrantRevision = retireGrant.Revision
	if present == 1 {
		return conditions, nil
	}
	retired, err := decode[storedPostgresReplicationOriginalRetired](
		postgresReplicationOriginalRetiredKind,
		rows[1],
		keys[1],
		revision,
	)
	if err != nil || retired.Attempt != ref ||
		!validPostgresReplicationInterruptedReceiptTime(retired.RecordedAt, retired.Observation.ObservedAt, at) ||
		(retired.Recovery != nil && (!retired.Recovery.valid(ref, loaded, rows[1].ModRevision) ||
			retired.Observation.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline))) ||
		(recorded.Recovery != nil && retired.Recovery == nil) {
		return nil, invalidPostgresReplicationInterruption()
	}
	retiredProof, err := retired.Observation.Reference(retireGrant)
	if err != nil {
		return nil, err
	}
	result.Phase, result.GrantRevision = PostgresReplicationInterruptedRestartPolicy, 0
	result.ReceiptRevision, result.ReceiptProof = rows[1].ModRevision, retiredProof
	if present == 2 {
		return conditions, nil
	}
	restart, err := decode[storedPostgresReplicationReplacementRestart](
		postgresReplicationReplacementRestartKind,
		rows[2],
		keys[2],
		revision,
	)
	if err != nil || restart.Attempt != ref || restart.RetiredRev != result.ReceiptRevision ||
		restart.RetiredProof != retiredProof ||
		restart.Policy != (change.RestartPolicy{Name: "unless-stopped"}) ||
		restart.AdmittedAt.Before(retired.RecordedAt) ||
		!validHistoricalPostgresRestartWindow(restart, ref, loaded, rows[2].ModRevision, at) {
		return nil, invalidPostgresReplicationInterruption()
	}
	restartGrant := executionplan.PostgresReplicationReplacementRestartGrant{
		Revision:                rows[2].ModRevision,
		AdmittedAt:              restart.AdmittedAt,
		ExpiresAt:               restart.ExpiresAt,
		Replay:                  true,
		OriginalGrant:           retireGrant,
		OriginalRetired:         retired.Observation,
		OriginalRetiredRevision: restart.RetiredRev,
		OriginalRetiredProof:    retiredProof,
		Policy:                  restart.Policy,
	}
	if restartGrant.Validate() != nil {
		return nil, invalidPostgresReplicationInterruption()
	}
	result.GrantRevision = restartGrant.Revision
	if present == 3 {
		return conditions, nil
	}
	restarted, err := decode[storedPostgresReplicationReplacementRestarted](
		postgresReplicationReplacementRestartedKind,
		rows[3],
		keys[3],
		revision,
	)
	if err != nil || restarted.Attempt != ref ||
		!validPostgresReplicationInterruptedReceiptTime(
			restarted.RecordedAt,
			restarted.Observation.Serving.ObservedAt,
			at,
		) || (restarted.Recovery != nil && (!restarted.Recovery.valid(ref, loaded, rows[3].ModRevision) ||
		restarted.Observation.Serving.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline))) ||
		(restart.Recovery != nil && restarted.Recovery == nil) {
		return nil, invalidPostgresReplicationInterruption()
	}
	proof, err := restarted.Observation.Reference(restartGrant)
	if err != nil {
		return nil, err
	}
	result.Phase, result.ReceiptRevision, result.ReceiptProof = PostgresReplicationInterruptedPublication, rows[3].ModRevision, proof
	result.settled = PostgresReplicationSettlementRuntime{
		Restart: restarted.Observation, RestartRev: result.ReceiptRevision, RestartGrant: restartGrant,
		TaskCreatedAt:              loaded.view.Work.Task.Task.CreatedAt,
		VerifyServingGrantRevision: witness.Request.GrantRevision, AccessProofRevision: witness.AccessProofRevision,
		originalRetirementRecovery: recorded.Recovery,
		replacementRestartRecovery: restart.Recovery,
	}
	return conditions, nil
}

func postgresReplicationSettlementHistoryGuards(
	keys []string,
	rows []*keyvalue.KeyValue,
	after int64,
	publicationRevision int64,
) ([]keyvalue.Condition, int, error) {
	guards := make([]keyvalue.Condition, len(rows))
	present := 0
	for index, row := range rows[:len(rows)-1] {
		guards[index].Key = keys[index]
		if row == nil {
			continue
		}
		if index != present || row.Version != 1 || row.Key != keys[index] || row.ModRevision <= after {
			return nil, 0, invalidPostgresReplicationInterruption()
		}
		guards[index].ModRevision = row.ModRevision
		present++
		after = row.ModRevision
	}
	last := len(rows) - 1
	publication := rows[last]
	if publicationRevision == 0 && publication != nil ||
		publicationRevision > 0 && (present != last || publication == nil || publication.Version != 1 ||
			publication.Key != keys[last] || publication.ModRevision != publicationRevision || publicationRevision <= after) {
		return nil, 0, invalidPostgresReplicationInterruption()
	}
	guards[last] = keyvalue.Condition{Key: keys[last], ModRevision: publicationRevision}
	return guards, present, nil
}

func validPostgresReplicationInterruptedWindow(admitted, expires time.Time, loaded snapshot, at time.Time) bool {
	return !admitted.After(at) && !expires.After(loaded.view.Attempt.Attempt.Deadline) &&
		!expires.After(loaded.view.Work.Task.Task.Deadline)
}

func validPostgresReplicationInterruptedReceiptTime(recorded, observed, at time.Time) bool {
	return recordcodec.IsCanonicalUTC(recorded) && !recorded.Before(observed) && !recorded.After(at)
}
