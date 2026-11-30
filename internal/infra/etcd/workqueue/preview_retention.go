package workqueue

import (
	"context"
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

const PreviewOwnerPrefix = "/v1/git-previews/owned/"
const previewRetentionKind = "execution-preview-retention"

type previewRetention struct {
	TaskID        string `json:"task_id"`
	OwnerKey      string `json:"owner_key"`
	OwnerRevision int64  `json:"owner_revision"`
}

func previewRetentionKey(taskID string) string {
	return root + "preview-retention/" + taskID
}

func validPreviewOwnerKey(key string) bool {
	id, ok := strings.CutPrefix(key, PreviewOwnerPrefix)
	digest, err := hex.DecodeString(id)
	return ok && err == nil && len(digest) == 32 && hex.EncodeToString(digest) == id
}

// PreparePreviewTaskRetention publishes a hold only for the exact native
// Tasks needed to withdraw a preview and release its Environment. The owner
// compare comes from the already-authorized lifecycle operation. Always join
// this fragment with the Task's first acceptance; it cannot be added later.
func PreparePreviewTaskRetention(taskID, kind string, guards []keyvalue.Condition) (Change, error) {
	switch kind {
	case "environment-create-preview", "route-create", "public-ingress-apply", "hierarchy-remove":
	default:
		return Change{}, nil
	}
	var owner keyvalue.Condition
	for _, guard := range guards {
		if !strings.HasPrefix(guard.Key, PreviewOwnerPrefix) {
			continue
		}
		if !validPreviewOwnerKey(guard.Key) || guard.Prefix || guard.ModRevision <= 0 ||
			owner.Key != "" && owner != guard {
			return Change{}, invalid("preview Task retention requires one exact active owner")
		}
		owner = guard
	}
	if owner.Key == "" {
		return Change{}, nil
	}
	if ids.Validate(ids.KindTask, taskID) != nil {
		return Change{}, invalid("preview Task retention has an invalid Task ID")
	}
	key := previewRetentionKey(taskID)
	record := previewRetention{TaskID: taskID, OwnerKey: owner.Key, OwnerRevision: owner.ModRevision}
	value, err := recordcodec.Encode(previewRetentionKind, record)
	if err != nil {
		return Change{}, err
	}
	return Change{
		Conditions: []keyvalue.Condition{owner, {Key: TaskKey(taskID)}, {Key: key}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	}, nil
}

// SupersedePreviewTaskRetention may be joined only with the exact native
// ownership journal compare and its replacement. Earlier head Tasks then
// follow normal retention while the latest head still has its own hold.
func SupersedePreviewTaskRetention(taskID string) (keyvalue.Mutation, error) {
	if ids.Validate(ids.KindTask, taskID) != nil {
		return keyvalue.Mutation{}, invalid("preview Task retention has an invalid superseded Task ID")
	}
	return keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: previewRetentionKey(taskID)}, nil
}

// ReleasePreviewTaskRetention compares the Task, pin, and live owner before
// removing an orphaned pin. A never-pinned Task is unchanged. Once this exact
// owner revision is retired it cannot be recreated, even if the PR reopens.
func (repository *Repository) ReleasePreviewTaskRetention(ctx context.Context, task TaskSnapshot,
	revision int64,
) (bool, error) {
	key := previewRetentionKey(task.Task.ID)
	read, err := repository.read(ctx, []string{key}, revision)
	if err != nil {
		return false, err
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return true, nil
	}
	hold, err := recordcodec.Decode[previewRetention](value.Value, previewRetentionKind)
	if err != nil || hold.TaskID != task.Task.ID || !validPreviewOwnerKey(hold.OwnerKey) ||
		hold.OwnerRevision <= 0 || hold.OwnerRevision >= value.ModRevision {
		return false, corrupt()
	}
	owner, err := repository.read(ctx, []string{hold.OwnerKey}, read.ReadRevision)
	if err != nil {
		return false, err
	}
	defer keyvalue.ClearValues(owner.Values)
	current := keyvalue.Condition{Key: hold.OwnerKey}
	if row := owner.Values[0]; row != nil {
		if row.ModRevision == hold.OwnerRevision {
			return false, nil
		}
		if row.ModRevision < hold.OwnerRevision {
			return false, corrupt()
		}
		current.ModRevision = row.ModRevision
	}
	result, err := repository.Commit(ctx, Change{
		Conditions: []keyvalue.Condition{
			{
				Key:         TaskKey(task.Task.ID),
				ModRevision: task.Revision,
			}, {Key: key, ModRevision: value.ModRevision}, current,
		},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: key}},
	})
	return result.Succeeded, err
}
