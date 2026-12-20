package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

// ReadPostgresReplicationWriterRestartExclusion opens the exact historical
// proof for a recovery scope. Absence grants no host effect.
func (repository *Repository) ReadPostgresReplicationWriterRestartExclusion(ctx context.Context,
	ref AttemptRef, revision int64, grant change.PostgresReplicationWriterFenceGrant, at time.Time,
) (PreparedPostgresReplicationWriterRestartExclusion, error) {
	var zero PreparedPostgresReplicationWriterRestartExclusion
	if grant.Revision <= 0 || !recordcodec.IsCanonicalUTC(at) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	result, _, err := repository.readPostgresReplicationWriterRestartExclusion(
		ctx,
		ref,
		loaded,
		grant.Preflight.Intent.FenceRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	grant.Replay = true
	if result.Grant != grant {
		return zero, invalidPostgresReplicationWriterFence()
	}
	return result, nil
}

func originalWriterFenceEffect(loaded snapshot) (change.Effect, bool) {
	var effect change.Effect
	if loaded.state.Plan.Operation != change.ChangeRuntime {
		return effect, false
	}
	cutover := loaded.state.Cutover
	if len(cutover.Receipts) >= 2 {
		effect = cutover.Receipts[1].Effect
	} else if len(cutover.Receipts) == 1 && cutover.Pending != nil {
		effect = *cutover.Pending
	}
	return effect, effect.Step == change.FenceOriginal && effect.Sequence == 2
}

func (repository *Repository) readPostgresReplicationWriterRestartExclusion(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	fenceRevision int64,
	at time.Time,
) (PreparedPostgresReplicationWriterRestartExclusion, workexecution.Input, error) {
	var zero PreparedPostgresReplicationWriterRestartExclusion
	var noEvidence workexecution.Input
	effect, ok := originalWriterFenceEffect(loaded)
	if !ok {
		return zero, noEvidence, invalidPostgresReplicationWriterFence()
	}
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	parentKey, physicalKey, proofKey := GrantKey(workID, 2), postgresReplicationWriterFenceKey(workID),
		postgresReplicationWriterRestartExclusionKey(workID)
	rows, err := repository.readExact(ctx, revision, parentKey, physicalKey, proofKey)
	if err != nil {
		return zero, noEvidence, err
	}
	defer keyvalue.ClearValues(rows)
	parent, err := decode[storedGrant](grantKind, rows[0], parentKey, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != fenceRevision ||
		parent != (storedGrant{Attempt: ref, Effect: effect}) {
		return zero, noEvidence, invalidPostgresReplicationWriterFence()
	}
	saved, recorded, err := openPostgresReplicationWriterFence(
		ref,
		revision,
		rows[1],
		nil,
		nil,
		postgresReplicationWriterFenceDeadline(loaded),
		at,
	)
	if err != nil || recorded <= fenceRevision ||
		saved.Recovery != (change.PostgresReplicationWriterFenceGrantRecovery{}) ||
		saved.Preflight.Intent.FenceRevision != fenceRevision ||
		saved.Preflight.Intent.Effect != effect {
		return zero, noEvidence, invalidPostgresReplicationWriterFence()
	}
	grant := saved.grant(recorded, true)
	grantEvidence := evidence(rows[1].Value, effect.Plan)
	checkpoint := loaded.view.Checkpoint
	if len(loaded.state.Cutover.Receipts) == 1 && (checkpoint.Revision != fenceRevision || checkpoint.Record == nil ||
		checkpoint.Record.Sequence != 3 || checkpoint.Record.Evidence != evidence(rows[0].Value, effect.Plan)) {
		return zero, noEvidence, invalidPostgresReplicationWriterFence()
	}
	result := PreparedPostgresReplicationWriterRestartExclusion{Grant: grant, Conditions: []keyvalue.Condition{
		{Key: parentKey, ModRevision: fenceRevision}, {Key: physicalKey, ModRevision: recorded},
		{Key: proofKey, ModRevision: rollbackOptionalRevision(rows[2])},
	}}
	if rows[2] == nil {
		return result, grantEvidence, nil
	}
	proof, err := decode[storedPostgresReplicationWriterRestartExclusion](
		postgresReplicationWriterRestartExclusionKind,
		rows[2],
		proofKey,
		revision,
	)
	if err != nil || rows[2].Version != 1 || rows[2].ModRevision <= recorded ||
		proof.Attempt != ref || proof.GrantEvidence != grantEvidence || !recordcodec.IsCanonicalUTC(proof.RecordedAt) ||
		proof.RecordedAt.Before(
			proof.Observation.ObservedAt,
		) || !proof.RecordedAt.Before(grant.ExpiresAt) || proof.RecordedAt.After(at) ||
		proof.RecordedAt.Sub(proof.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return zero, noEvidence, invalidPostgresReplicationWriterFence()
	}
	result.Evidence, err = proof.Observation.Reference(grant)
	if err != nil {
		return zero, noEvidence, err
	}
	result.Observation, result.RecordedAt, result.ReplayRevision = proof.Observation, proof.RecordedAt, rows[2].ModRevision
	return result, grantEvidence, nil
}
