package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// RetireGitRestorationWork retires only the compensation input owned by a
// collected Task. Its original Release Work may already have been collected.
func (ledger *ReleaseLedger) RetireGitRestorationWork(ctx context.Context, view workqueue.View,
	at time.Time, final bool,
) (bool, workqueue.Change, error) {
	var empty workqueue.Change
	task, item := view.Task.Task, view.Item.Item
	if task.CollectionStartedAt == nil || task.FinishedAt == nil || task.Progress.Unsettled() != 0 ||
		!workexecution.IsGitReleaseRestoration(task, item) || item.Input == nil ||
		item.Phase != workexecution.Settled || item.ActiveAttemptID != "" || at.Before(*task.CollectionStartedAt) {
		return false, empty, invalidGitReleaseRestoration("Git restoration still retains execution authority")
	}
	key := GitReleaseRestorationInputKey(item.ID)
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: view.ReadRevision})
	if err != nil {
		return false, empty, err
	}
	if read == nil || read.ReadRevision != view.ReadRevision || len(read.Values) != 1 || read.Values[0] == nil {
		return false, empty, invalidGitReleaseRestoration("Git restoration has no retained input for collection")
	}
	defer keyvalue.ClearValues(read.Values)
	entry := read.Values[0]
	input, err := recordcodec.Decode[gitReleaseRestorationInput](entry.Value, "git-release-restoration-input")
	digest := sha256.Sum256(entry.Value)
	if err != nil || entry.Key != key || entry.ModRevision <= 0 || entry.ModRevision > view.Item.Revision ||
		input.WorkItemID != item.ID || input.Source.TaskID != task.ID || input.Source.Executor.HostID != item.Placement.HostID ||
		input.Source.Input.ID != item.Input.ID || hex.EncodeToString(digest[:]) != item.Input.SHA256 ||
		input.Authority.DeployInput != task.Intent || input.Authority.ValidateSource(input.Source) != nil {
		return false, empty, invalidGitReleaseRestoration(
			"Git restoration collection input differs from its native Work",
		)
	}
	change := workqueue.Change{Conditions: []keyvalue.Condition{{Key: key, ModRevision: entry.ModRevision}}}
	if final {
		change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: key}}
	}
	return true, change, nil
}
