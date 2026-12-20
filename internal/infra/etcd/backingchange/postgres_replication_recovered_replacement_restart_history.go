package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) openRecoveredPostgresRestartGrant(ctx context.Context, ref AttemptRef, loaded snapshot,
	retired PreparedPostgresReplicationOriginalRetired, retiredAt, at time.Time,
) (PreparedPostgresReplicationReplacementRestart, error) {
	var zero PreparedPostgresReplicationReplacementRestart
	key, revision := postgresReplicationReplacementRestartKey(ref.WorkID), loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guard := keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		retired.Change.Conditions, []keyvalue.Condition{guard})
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationReplacementRestart{Change: workqueue.Change{Conditions: guards},
		Grant: executionplan.PostgresReplicationReplacementRestartGrant{OriginalGrant: retired.Grant,
			OriginalRetired: retired.Observation, OriginalRetiredProof: retired.Evidence,
			OriginalRetiredRevision: retired.ReplayRevision, Policy: change.RestartPolicy{Name: "unless-stopped"}}}
	if rows[0] == nil {
		result.Absent = true
		return result, nil
	}
	saved, err := decode[storedPostgresReplicationReplacementRestart](
		postgresReplicationReplacementRestartKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || saved.Attempt != ref || saved.RetiredProof != retired.Evidence ||
		saved.RetiredRev != retired.ReplayRevision || saved.Policy != result.Grant.Policy || saved.AdmittedAt.Before(retiredAt) ||
		!validHistoricalPostgresRestartWindow(saved, ref, loaded, guard.ModRevision, at) {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	result.Grant.Revision, result.Grant.Replay = guard.ModRevision, true
	result.Grant.AdmittedAt, result.Grant.ExpiresAt = saved.AdmittedAt, saved.ExpiresAt
	if result.Grant.Validate() != nil {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	result.ReplayRevision = guard.ModRevision
	return result, nil
}
