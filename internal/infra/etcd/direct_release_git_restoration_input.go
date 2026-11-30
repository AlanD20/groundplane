package etcd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type gitReleaseRestorationInput struct {
	WorkItemID  string                                   `json:"work_item_id"`
	CandidateID string                                   `json:"candidate_release_id"`
	PriorID     string                                   `json:"prior_release_id"`
	Source      workexecution.Attempt                    `json:"source"`
	Authority   releaseexecution.GitRestorationAuthority `json:"authority"`
}

func GitReleaseRestorationInputKey(workID string) string {
	return "/v1/execution/git-release-restoration-inputs/" + workID
}

// GitReleaseRestorationAuthority binds the retained receipts to the native
// Deploy intent, using typed source ancestry also understood by the Agent.
func GitReleaseRestorationAuthority(
	task workexecution.Task,
	sources GitReleaseRestorationSources,
) (*releaseexecution.GitRestorationAuthority, error) {
	var edge *workexecution.Attempt
	if sources.EdgeFailure.Revision > 0 {
		edge = &sources.EdgeFailure.Attempt
	}
	return releaseexecution.NewGitRestorationAuthority(task.Intent, sources.Source.Attempt, edge, sources.EdgeNoStart)
}

// EncodeGitReleaseRestorationInput seals the actual forward and edge receipts.
// The restored workload retains the successful attempt's Plan ID.
func EncodeGitReleaseRestorationInput(
	view workqueue.View,
	sources GitReleaseRestorationSources,
) ([]byte, workexecution.Input, error) {
	authority, err := GitReleaseRestorationAuthority(view.Task.Task, sources)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	input := gitReleaseRestorationInput{
		WorkItemID: view.Item.Item.ID, CandidateID: sources.Release.Intent.ID,
		PriorID: sources.PriorRuntime.ReleaseID, Source: sources.Source.Attempt, Authority: *authority,
	}
	value, err := recordcodec.Encode("git-release-restoration-input", input)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	if len(value) > keyvalue.MaximumBytes {
		clear(value)
		return nil, workexecution.Input{}, invalidGitReleaseRestoration(
			"Git restoration input exceeds its storage budget",
		)
	}
	digest := sha256.Sum256(value)
	return value, workexecution.Input{ID: input.Source.Input.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}

// GitReleaseRestorationInputCondition compares the retained prepared bytes and
// the digest-bearing native Work in the caller's fixed-revision snapshot.
func (ledger *ReleaseLedger) GitReleaseRestorationInputCondition(ctx context.Context, view workqueue.View,
	sources GitReleaseRestorationSources,
) (keyvalue.Condition, error) {
	var empty keyvalue.Condition
	expected, ref, err := EncodeGitReleaseRestorationInput(view, sources)
	if err != nil {
		return empty, err
	}
	defer clear(expected)
	if view.Item.Item.Input == nil || ref != *view.Item.Item.Input {
		return empty, invalidGitReleaseRestoration("Git restoration input digest differs from its sealed cause")
	}
	key := GitReleaseRestorationInputKey(view.Item.Item.ID)
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: view.ReadRevision})
	if err != nil {
		return empty, err
	}
	if read == nil || read.ReadRevision != view.ReadRevision || len(read.Values) != 1 || read.Values[0] == nil {
		return empty, invalidGitReleaseRestoration("Git restoration has no retained executable input")
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value.Key != key || value.ModRevision <= 0 || value.ModRevision > view.Item.Revision ||
		!bytes.Equal(value.Value, expected) {
		return empty, invalidGitReleaseRestoration("retained Git restoration input differs from the verified cause")
	}
	return keyvalue.Condition{Key: key, ModRevision: value.ModRevision}, nil
}
