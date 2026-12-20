package workqueue

import (
	"bytes"
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

// ReadAcceptedTaskReplay binds a still-pending protected request to the exact
// accepted Task, including after promotion changes Task.Intent to the native
// execution proof. Callers must clear the returned encrypted intent/body and
// join the returned fixed-revision compares to any resulting publication.
func (repository *Repository) ReadAcceptedTaskReplay(ctx context.Context, task TaskSnapshot, revision int64) (
	idempotency.IdempotencyMarker, []keyvalue.Condition, error,
) {
	var zero idempotency.IdempotencyMarker
	native := task.Task
	if task.Revision <= 0 || revision < task.Revision || native.Validate() != nil || native.AcceptedIntent == nil ||
		native.FinishedAt != nil {
		return zero, nil, invalid("accepted request replay requires its captured unfinished Task")
	}
	taskKey, bindingKey := TaskKey(native.ID), replayBindingKey(native.ID)
	read, err := repository.read(ctx, []string{taskKey, bindingKey}, revision)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	current, saved := read.Values[0], read.Values[1]
	if current == nil || current.Key != taskKey || current.ModRevision != task.Revision || saved == nil ||
		saved.Key != bindingKey ||
		saved.Version != 1 ||
		saved.ModRevision <= 0 ||
		saved.ModRevision > task.Revision {
		return zero, nil, corrupt()
	}
	expected, err := EncodeTask(native)
	defer clear(expected)
	if err != nil || !bytes.Equal(expected, current.Value) {
		return zero, nil, corrupt()
	}
	binding, err := recordcodec.Decode[taskReplayBinding](saved.Value, "execution_replay")
	if err != nil || binding.Accepted == nil || binding.Accepted.Input != *native.AcceptedIntent ||
		binding.Accepted.Action != native.Action || binding.Accepted.TargetID != native.TargetID || binding.Accepted.Scope != native.Scope {
		return zero, nil, corrupt()
	}
	markerKey, err := idempotency.IdempotencyMarkerKey(binding.IdempotencyLocator)
	if err != nil {
		return zero, nil, err
	}
	markers, err := repository.read(ctx, []string{markerKey}, revision)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(markers.Values)
	value := markers.Values[0]
	if value == nil || value.Key != markerKey || value.Version != 1 || value.ModRevision != saved.ModRevision {
		return zero, nil, corrupt()
	}
	marker, err := idempotency.DecodeIdempotencyMarker(value.Value, binding.IdempotencyLocator)
	if err != nil {
		return zero, nil, err
	}
	if marker.Kind != idempotency.IdempotencyMarkerTask || marker.State != idempotency.IdempotencyMarkerPending ||
		marker.TaskID != native.ID ||
		!marker.CreatedAt.Equal(native.CreatedAt) ||
		!marker.UpdatedAt.Equal(native.CreatedAt) ||
		marker.Intent.CiphertextDigest != binding.Accepted.CiphertextDigest {
		clear(marker.Intent.Ciphertext)
		clear(marker.Response.Body)
		return zero, nil, corrupt()
	}
	return marker, []keyvalue.Condition{
		{Key: taskKey, ModRevision: task.Revision},
		{Key: bindingKey, ModRevision: saved.ModRevision},
		{Key: markerKey, ModRevision: value.ModRevision},
	}, nil
}
