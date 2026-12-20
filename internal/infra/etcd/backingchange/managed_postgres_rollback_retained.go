package backingchange

import (
	"context"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readManagedPostgresRollbackRetained(
	ctx context.Context,
	source ManagedPostgresRollbackSource,
	publicationRevision int64,
	servingProof workexecution.Input,
	retired *executionplan.PostgresReplicationOriginalRetired,
) (PostgresFencePresent, []keyvalue.Condition, error) {
	var zero PostgresFencePresent
	ref, revision := source.ForwardAttempt, source.ReadRevision
	original, plan := source.Original, source.Forward
	fence, guards, err := repository.readManagedPostgresRollbackForwardFence(ctx, source, retired)
	if err != nil {
		return zero, nil, err
	}
	if fence.ContainerID != original.Primary.ContainerID || !fence.StartedAt.Equal(original.Primary.StartedAt) ||
		fence.Storage != original.PrimaryStorage {
		return zero, nil, invalidManagedPostgresRollbackSource()
	}
	artifact, _, err := backingpostgresruntime.Select(source.OriginalPostgres)
	if err != nil {
		return zero, nil, err
	}
	key := PostgresRetainedPhysicalKey(plan.Environment, plan.PriorVolume, ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	retained, err := decode[PostgresRetainedPhysical](postgresRetainedPhysicalKind, rows[0], key, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != publicationRevision ||
		!matchesManagedPostgresRollbackRetained(
			source,
			retained,
			fence,
			servingProof,
			artifact.GetAuthorizedVolumeDir(),
		) {
		return zero, nil, invalidManagedPostgresRollbackSource()
	}
	guards = append(guards, keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision})
	return fence, guards, nil
}

func (repository *Repository) readManagedPostgresRollbackForwardFence(
	ctx context.Context,
	source ManagedPostgresRollbackSource,
	retired *executionplan.PostgresReplicationOriginalRetired,
) (PostgresFencePresent, []keyvalue.Condition, error) {
	var zero PostgresFencePresent
	if source.Forward.Operation == change.ChangeRuntime {
		if retired == nil || !retired.ExitedCleanly || retired.RestartPolicy != (change.RestartPolicy{Name: "no"}) ||
			source.RetirementProof.Validate() != nil {
			return zero, nil, invalidManagedPostgresRollbackSource()
		}
		return PostgresFencePresent{
			ContainerID:     retired.ContainerID,
			StartedAt:       retired.StartedAt,
			FinishedAt:      retired.FinishedAt,
			Storage:         retired.Storage,
			Status:          "exited",
			RestartDisabled: true,
		}, nil, nil
	}
	ref, revision := source.ForwardAttempt, source.ReadRevision
	receipt := source.Cutover.Receipts[1]
	saved, _, guards, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](ctx, repository, ref, revision,
		receipt, postgresFenceReceiptKey(ref.WorkID), postgresFenceReceiptKind)
	if err != nil {
		return zero, nil, err
	}
	fence := saved.Request.Present
	if saved.Attempt != ref || fence == nil || saved.Request.Absence != nil ||
		saved.Request.ObservedAt.Before(fence.FinishedAt) ||
		!slices.Contains(
			guards,
			keyvalue.Condition{
				Key:         GrantKey(ref.WorkID, receipt.Effect.Sequence),
				ModRevision: saved.Request.GrantRevision,
			},
		) {
		return zero, nil, invalidManagedPostgresRollbackSource()
	}
	return *fence, guards, nil
}

func matchesManagedPostgresRollbackRetained(source ManagedPostgresRollbackSource, retained PostgresRetainedPhysical,
	fence PostgresFencePresent, servingProof workexecution.Input, volumeDirectory string,
) bool {
	plan, original := source.Forward, source.Original
	action, fenceProof := workexecution.ActionRestore, source.Cutover.Receipts[1].Proof
	if plan.Operation == change.ChangeRuntime {
		action, fenceProof = workexecution.ActionUpdate, source.RetirementProof
	}
	return retained.validate() == nil && retained.Action == action && retained.RetiredBy == source.ForwardAttempt &&
		retained.ApprovedPlan == source.Cutover.Plan && retained.ServingProof == servingProof &&
		retained.FenceProof == fenceProof && retained.ManagedPredecessor != nil &&
		*retained.ManagedPredecessor == original && retained.Runtime != nil && *retained.Runtime == original.Primary &&
		retained.Fence != nil && *retained.Fence == fence && retained.VolumeDirectory == volumeDirectory &&
		retained.Volume.ID == plan.PriorVolume && retained.ServingVolumeAtCutover == plan.CandidateVolume &&
		retained.ReactivatedBy == nil && retained.RetainUntil == nil
}
