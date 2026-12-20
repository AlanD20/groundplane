package workqueue

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

// UnassignedRevocationConditions binds the generic zero-attempt proof to an
// operation-owned aggregate cleanup. The caller must retain all comparisons
// until it settles the public Task and releases its operation-specific fences.
func (repository *Repository) UnassignedRevocationConditions(
	ctx context.Context,
	view View,
) ([]keyvalue.Condition, error) {
	item, task := view.Item.Item, view.Task.Task
	if view.ReadRevision <= 0 || view.Item.Revision <= 0 || task.Stop == nil ||
		item.Outcome != task.Stop.Outcome || item.Result == nil || item.Result.ID != revocationResultID(item) {
		return nil, corrupt()
	}
	if err := repository.validateRevocationResult(ctx, view.Task, view.Item, view.ReadRevision); err != nil {
		return nil, err
	}
	key := revocationResultKey(item.ID)
	read, err := repository.read(ctx, []string{key}, view.ReadRevision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] == nil || read.Values[0].Key != key || read.Values[0].ModRevision != view.Item.Revision {
		return nil, corrupt()
	}
	return []keyvalue.Condition{{Key: key, ModRevision: view.Item.Revision},
		{Key: AttemptIndexPrefix(item.ID), Prefix: true}}, nil
}

func (repository *Repository) validateRevocationResult(ctx context.Context, task TaskSnapshot,
	snapshot ItemSnapshot, revision int64,
) error {
	item := snapshot.Item
	if item.Result == nil || item.Result.ID != revocationResultID(item) {
		return nil // Operation-owned completion evidence is validated by its owner.
	}
	read, err := repository.read(ctx, []string{revocationResultKey(item.ID)}, revision)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil || len(value.Value) > 4096 || item.Input == nil || !item.ForwardRevoked ||
		item.Phase != workexecution.Settled || item.AttemptNumber != 0 || item.ActiveAttemptID != "" ||
		item.Cleanup != workexecution.CleanupNone || item.CleanupResult != nil || item.FirstFailure != nil ||
		item.Outcome != workexecution.Cancelled && item.Outcome != workexecution.Superseded {
		return corrupt()
	}
	proof, err := recordcodec.Decode[revocationResult](value.Value, "execution_revocation_result")
	if err != nil || proof.TaskID != task.Task.ID || proof.WorkID != item.ID || proof.Input != *item.Input ||
		proof.Outcome != item.Outcome || !recordcodec.IsCanonicalUTC(proof.RevokedAt) ||
		!recordcodec.IsCanonicalUTC(proof.RecordedAt) || proof.RevokedAt.Before(item.CreatedAt) ||
		proof.RecordedAt.Before(proof.RevokedAt) || !proof.RecordedAt.Equal(item.UpdatedAt) {
		return corrupt()
	}
	digest := sha256.Sum256(value.Value)
	if hex.EncodeToString(digest[:]) != item.Result.SHA256 {
		return corrupt()
	}
	attempts, err := repository.store.Range(ctx, keyvalue.RangeRequest{
		Prefix: AttemptIndexPrefix(item.ID), Limit: 1, Revision: revision,
	})
	if err != nil {
		return err
	}
	if attempts == nil || attempts.ReadRevision != revision {
		return corrupt()
	}
	defer keyvalue.ClearRangeValues(attempts.Values)
	if len(attempts.Values) != 0 || attempts.More {
		return corrupt()
	}
	return nil
}
