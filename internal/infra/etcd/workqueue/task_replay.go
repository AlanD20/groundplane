package workqueue

import (
	"context"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func replayBindingKey(taskID string) string { return root + "tasks/" + taskID + "/replay" }

type taskReplayBinding struct {
	idempotency.IdempotencyLocator
	Accepted *acceptedTaskReplayBinding `json:"accepted,omitempty"`
}

type acceptedTaskReplayBinding struct {
	Input            workexecution.Input  `json:"input"`
	CiphertextDigest string               `json:"ciphertext_digest"`
	Action           workexecution.Action `json:"action"`
	TargetID         string               `json:"target_id"`
	Scope            workexecution.Scope  `json:"scope"`
}

// The replay record keeps the locator and non-secret comparators. Encrypted
// request intent and response stay in the existing idempotency record.
func bindReplay(change *Change, task workexecution.Task, marker idempotency.IdempotencyMarker) error {
	if idempotency.ValidateIdempotencyMarker(marker) != nil || marker.Kind != idempotency.IdempotencyMarkerTask ||
		marker.State != idempotency.IdempotencyMarkerPending || marker.TaskID != task.ID ||
		!marker.CreatedAt.Equal(task.CreatedAt) || !marker.UpdatedAt.Equal(task.CreatedAt) {
		return invalid("execution publication requires its matching pending request replay")
	}
	binding := taskReplayBinding{IdempotencyLocator: marker.Locator}
	if task.AcceptedIntent != nil {
		binding.Accepted = &acceptedTaskReplayBinding{
			Input:            *task.AcceptedIntent,
			CiphertextDigest: marker.Intent.CiphertextDigest,
			Action:           task.Action,
			TargetID:         task.TargetID,
			Scope:            task.Scope,
		}
	}
	value, err := encode("execution_replay", binding)
	if err != nil {
		return err
	}
	change.Conditions = append(change.Conditions, keyvalue.Condition{Key: replayBindingKey(task.ID)})
	change.Mutations = append(change.Mutations, keyvalue.Mutation{Type: keyvalue.MutationPut,
		Key: replayBindingKey(task.ID), Value: value})
	return nil
}

// PrepareTaskFinish joins the public outcome and request replay lifecycle. The
// caller joins any operation-owned aggregate settlement before committing.
// A reopened Task keeps its original accepted response; finishing it again only
// advances the marker's terminal state and retention window.
func (repository *Repository) PrepareTaskFinish(ctx context.Context, task TaskSnapshot,
	at, retainUntil time.Time,
) (Change, error) {
	next, err := workexecution.CompleteTask(task.Task, at, retainUntil)
	if err != nil {
		return Change{}, err
	}
	change, err := repository.prepareFinishedReplay(ctx, task, next, at)
	if err != nil {
		return Change{}, err
	}
	reservation, err := repository.prepareTaskReservationRelease(ctx, task)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return Change{}, err
	}
	change.Conditions = append(change.Conditions, reservation.Conditions...)
	change.Mutations = append(change.Mutations, reservation.Mutations...)
	if task.Task.Action == workexecution.ActionRollback && backingRollbackRetentionScope(task.Task) &&
		next.Outcome == workexecution.Succeeded {
		retention, err := repository.prepareBackingRollbackRetentionRelease(
			ctx,
			task,
			"",
			0,
			backingRollbackSuccessfulFinish,
		)
		if err != nil {
			keyvalue.ClearMutationValues(change.Mutations)
			return Change{}, err
		}
		joined, err := JoinChanges(change, retention)
		if err != nil {
			keyvalue.ClearMutationValues(change.Mutations)
		}
		return joined, err
	}
	return change, nil
}

// PreparePlanningRejection joins a no-work failure with request replay and Task
// retention. The operation owner must join its saved failure evidence and
// release of planning-only resource fences. No execution graph can be discarded.
func (repository *Repository) PreparePlanningRejection(ctx context.Context, task TaskSnapshot,
	outcome workexecution.Outcome, evidence workexecution.Input, at, retainUntil time.Time,
) (Change, error) {
	next, err := workexecution.RejectPlanning(task.Task, outcome, evidence, at, retainUntil)
	if err != nil {
		return Change{}, err
	}
	change, err := repository.prepareFinishedReplay(ctx, task, next, at)
	if err != nil {
		return Change{}, err
	}
	change.Conditions = append(change.Conditions, keyvalue.Condition{Key: TaskItemsPrefix(task.Task.ID), Prefix: true})
	return change, nil
}

func (repository *Repository) prepareFinishedReplay(ctx context.Context, task TaskSnapshot,
	next workexecution.Task, at time.Time,
) (Change, error) {
	read, err := repository.read(ctx, []string{replayBindingKey(task.Task.ID)}, 0)
	if err != nil {
		return Change{}, err
	}
	if read.Values[0] == nil {
		return Change{}, corrupt()
	}
	binding, err := recordcodec.Decode[taskReplayBinding](read.Values[0].Value, "execution_replay")
	if err != nil {
		return Change{}, err
	}
	markerKey, err := idempotency.IdempotencyMarkerKey(binding.IdempotencyLocator)
	if err != nil {
		return Change{}, corrupt()
	}
	markers, err := repository.read(ctx, []string{markerKey}, read.ReadRevision)
	if err != nil {
		return Change{}, err
	}
	if markers.Values[0] == nil {
		return Change{}, corrupt()
	}
	marker, err := idempotency.DecodeIdempotencyMarker(markers.Values[0].Value, binding.IdempotencyLocator)
	if err != nil {
		return Change{}, err
	}
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	if marker.Kind != idempotency.IdempotencyMarkerTask || marker.TaskID != task.Task.ID ||
		!marker.CreatedAt.Equal(task.Task.CreatedAt) || at.Before(marker.UpdatedAt) {
		return Change{}, corrupt()
	}
	previousRetention := marker.RetainUntil
	marker.State = idempotency.IdempotencyMarkerFailed
	if next.Outcome == workexecution.Succeeded {
		marker.State = idempotency.IdempotencyMarkerCompleted
	}
	marker.UpdatedAt, marker.TerminalAt, marker.RetainUntil = at, at, at.Add(idempotency.MarkerRetention)
	value, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		return Change{}, err
	}
	retentionKey, err := idempotency.IdempotencyRetentionKey(markerKey, marker.RetainUntil)
	if err != nil {
		return Change{}, err
	}
	reference, err := json.Marshal(idempotency.RetentionReferenceJSON{Schema: 1, MarkerKey: markerKey})
	if err != nil {
		return Change{}, err
	}
	change, err := taskChange(task, next)
	if err != nil {
		return Change{}, err
	}
	change.Conditions = append(change.Conditions,
		keyvalue.Condition{Key: replayBindingKey(task.Task.ID), ModRevision: read.Values[0].ModRevision},
		keyvalue.Condition{Key: markerKey, ModRevision: markers.Values[0].ModRevision})
	change.Mutations = append(change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: markerKey, Value: value},
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: retentionKey, Value: reference})
	if !previousRetention.IsZero() && !previousRetention.Equal(marker.RetainUntil) {
		oldKey, err := idempotency.IdempotencyRetentionKey(markerKey, previousRetention)
		if err != nil {
			return Change{}, err
		}
		change.Mutations = append(change.Mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: oldKey})
	}
	// A local Git Fetch first becomes admissible when the successful terminal
	// Task and its exact receipt publish together. The image journal can settle
	// earlier without making the Group's Fetch witness available.
	if requestID, ok := groupFetchRun(next); ok {
		if receiptRun, exact := idempotency.GitServiceFetchRun(binding.IdempotencyLocator); exact &&
			receiptRun == requestID && binding.ScopeID == next.Scope.EnvironmentID {
			change.Mutations, err = gitgroupauthority.AppendMutations(change.Mutations,
				gitgroupauthority.Environment(next.Scope.EnvironmentID))
			if err != nil {
				return Change{}, err
			}
		}
	}
	return change, nil
}
