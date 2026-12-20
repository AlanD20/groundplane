package backingchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) preparePostgresReplicationTaskFinish(ctx context.Context, ref AttemptRef, loaded snapshot,
) (workqueue.Change, error) {
	var zero workqueue.Change
	plan, view := loaded.state.Plan, loaded.view
	terminal, revision := view.Attempt.Attempt, view.Work.ReadRevision
	if terminal.Result == nil || loaded.state.Cutover.Pending != nil || len(loaded.state.Cutover.Receipts) != 6 {
		return zero, invalidPostgresReplicationPublication()
	}
	keys := []string{postgresReplicationPublicationKey(ref.WorkID),
		blueprints.EnvironmentBlueprintRootKey(plan.Environment, ref.TaskID),
		blueprints.EnvironmentBlueprintEffectiveProjectionKey(plan.Environment, ref.TaskID),
		PostgresRetainedPhysicalKey(plan.Environment, plan.PriorVolume, ref.WorkID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards := loaded.guards(ref)
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.Version != 1 || row.ModRevision != view.Attempt.Revision {
			return zero, invalidPostgresReplicationPublication()
		}
		guards = append(guards, keyvalue.Condition{Key: row.Key, ModRevision: row.ModRevision})
	}
	history, err := decode[postgresReplicationPublication](
		postgresReplicationPublicationKind,
		rows[0],
		keys[0],
		revision,
	)
	if err != nil || history.Attempt != ref || history.Proof != *terminal.Result || history.OriginalDesiredRev <= 0 ||
		history.OriginalDesiredRev >= view.Attempt.Revision || len(history.OriginalApplied) == 0 || len(history.OriginalPostgres) == 0 {
		return zero, invalidPostgresReplicationPublication()
	}
	compiled, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(rows[2].Value)
	if err != nil || compiled.EnvironmentID != plan.Environment || compiled.RevisionID != ref.TaskID ||
		compiled.BackingRuntime != nil {
		return zero, invalidPostgresReplicationPublication()
	}
	checksum := sha256.Sum256(compiled.ComposeArtifact)
	seal, err := blueprints.DecodeEnvironmentBlueprintSeal(rows[1].Value)
	if hex.EncodeToString(checksum[:]) != history.ArtifactSHA256 || err != nil || seal.RevisionID != ref.TaskID ||
		seal.EnvironmentID != plan.Environment || seal.RenderGeneration != compiled.RenderGeneration {
		return zero, invalidPostgresReplicationPublication()
	}
	retained, err := decode[PostgresRetainedPhysical](postgresRetainedPhysicalKind, rows[3], keys[3], revision)
	if err != nil || retained.validate() != nil || retained.RetiredBy != ref ||
		retained.ServingProof != history.Proof ||
		retained.Volume.ID != plan.PriorVolume ||
		retained.ServingVolumeAtCutover != plan.CandidateVolume {
		return zero, invalidPostgresReplicationPublication()
	}
	return workqueue.Change{Conditions: guards}, nil
}
