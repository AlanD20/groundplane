package gitdelivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	pullRequestQueue                = root + "webhook/pull-requests/"
	pullRequestQueueKind            = "git-delivery-pull-request-wakes"
	pullRequestWakeIDKind  ids.Kind = "prw"
	pullRequestSourceLimit          = 256
	pullRequestSourcePage           = 4
	pullRequestQueueTries           = 3
)

type PullRequestWakeSource struct {
	ConnectionID         string   `json:"connection_id"`
	ConnectionScopeKind  ids.Kind `json:"connection_scope_kind"`
	ConnectionScopeID    string   `json:"connection_scope_id"`
	ConnectionGeneration int64    `json:"connection_generation"`
	InstallationID       int64    `json:"installation_id"`
	RepositoryID         int64    `json:"repository_id"`
}

// PullRequestWake identifies only what must be read again from GitHub. It
// carries no webhook action, branch, commit, or preview admission authority.
type PullRequestWake struct {
	Source PullRequestWakeSource
	Number int64
}

type PullRequestWakeReceipt struct {
	Wake   PullRequestWake
	marker string
}

type queuedPullRequestWake struct {
	Number int64  `json:"number"`
	Marker string `json:"marker"`
}

type pullRequestWakeQueue struct {
	Source  PullRequestWakeSource   `json:"source"`
	Pending []queuedPullRequestWake `json:"pending"`
}

func (source PullRequestWakeSource) valid() bool {
	return (source.ConnectionScopeKind == ids.KindTenant || source.ConnectionScopeKind == ids.KindProject) &&
		ids.Validate(githubconnection.IDKind, source.ConnectionID) == nil &&
		ids.Validate(source.ConnectionScopeKind, source.ConnectionScopeID) == nil &&
		source.ConnectionGeneration > 0 && source.InstallationID > 0 && source.RepositoryID > 0
}

func (source PullRequestWakeSource) key() string {
	identity := fmt.Sprintf(
		"%s/%s/%s/%d/%d/%d", source.ConnectionScopeKind, source.ConnectionScopeID,
		source.ConnectionID, source.ConnectionGeneration, source.InstallationID, source.RepositoryID,
	)
	digest := sha256.Sum256([]byte(identity))
	return pullRequestQueue + hex.EncodeToString(digest[:])
}

// QueuePullRequestWake atomically records a hint with the active credential
// and configured preview source guards from signed webhook intake.
func (service *Service) QueuePullRequestWake(
	ctx context.Context, wake PullRequestWake, guards []keyvalue.Condition,
) error {
	if !wake.Source.valid() || wake.Number <= 0 || len(guards) == 0 {
		return errs.New(errs.KindValidationFailed, "GitHub pull request wake or source guards are invalid")
	}
	item := queuedPullRequestWake{Number: wake.Number, Marker: ids.New(pullRequestWakeIDKind)}
	key := wake.Source.key()
	for range pullRequestQueueTries {
		queue, revision, err := service.readPullRequestWakeQueue(ctx, wake.Source)
		if err != nil {
			return err
		}
		if index := queue.findNumber(wake.Number); index >= 0 {
			queue.Pending = slices.Delete(queue.Pending, index, index+1)
		} else if len(queue.Pending) >= pullRequestSourceLimit {
			return errs.New(errs.KindExecutionWriteContention, "GitHub pull request wake queue is full")
		}
		queue.Pending = append(queue.Pending, item)
		applied, err := service.writePullRequestWakeQueue(ctx, queue, append(
			[]keyvalue.Condition{condition(key, revision)}, guards...,
		))
		if applied || err != nil {
			return err
		}
	}
	return pullRequestWakeContention()
}

// PendingPullRequestWakes reads one bounded page of sources. The cursor is
// opaque to callers. Receipt consumers must recheck current source policy and
// credentials and read live GitHub state before taking any preview action.
func (service *Service) PendingPullRequestWakes(
	ctx context.Context, after string,
) ([]PullRequestWakeReceipt, string, error) {
	if after != "" && !strings.HasPrefix(after, pullRequestQueue) {
		return nil, "", errs.New(errs.KindValidationFailed, "GitHub pull request wake cursor is invalid")
	}
	page, err := service.repository.store.Range(ctx, keyvalue.RangeRequest{
		Prefix: pullRequestQueue, StartExclusive: after, Limit: pullRequestSourcePage,
	})
	if err != nil {
		return nil, "", err
	}
	var receipts []PullRequestWakeReceipt
	var next string
	for _, entry := range page.Values {
		queue, err := decodePullRequestWakeQueue(entry)
		if err != nil {
			return nil, "", err
		}
		for _, pending := range queue.Pending {
			receipts = append(receipts, PullRequestWakeReceipt{
				Wake: PullRequestWake{Source: queue.Source, Number: pending.Number}, marker: pending.Marker,
			})
		}
		if page.More {
			next = entry.Key
		}
	}
	return receipts, next, nil
}

// CompletePullRequestWake acknowledges only the receipt the worker read. An
// event arriving during its live provider read stays pending for another read.
func (service *Service) CompletePullRequestWake(ctx context.Context, receipt PullRequestWakeReceipt) error {
	return service.CompletePullRequestWakeFenced(ctx, receipt, nil)
}

// CompletePullRequestWakeFenced additionally compares durable observation or
// exclusion authority in the exact marker acknowledgement transaction.
func (service *Service) CompletePullRequestWakeFenced(
	ctx context.Context,
	receipt PullRequestWakeReceipt,
	guards []keyvalue.Condition,
) error {
	wake := receipt.Wake
	if !wake.Source.valid() || wake.Number <= 0 || ids.Validate(pullRequestWakeIDKind, receipt.marker) != nil {
		return errs.New(errs.KindValidationFailed, "GitHub pull request wake receipt is invalid")
	}
	for range pullRequestQueueTries {
		queue, revision, err := service.readPullRequestWakeQueue(ctx, wake.Source)
		if err != nil {
			return err
		}
		index := queue.findNumber(wake.Number)
		if index < 0 || queue.Pending[index].Marker != receipt.marker {
			return nil
		}
		queue.Pending = slices.Delete(queue.Pending, index, index+1)
		applied, err := service.writePullRequestWakeQueue(
			ctx, queue, append([]keyvalue.Condition{condition(wake.Source.key(), revision)}, guards...),
		)
		if applied || err != nil {
			return err
		}
	}
	return pullRequestWakeContention()
}

func (service *Service) readPullRequestWakeQueue(
	ctx context.Context, source PullRequestWakeSource,
) (pullRequestWakeQueue, int64, error) {
	current, err := service.repository.store.Get(ctx, source.key())
	if err != nil {
		return pullRequestWakeQueue{}, 0, err
	}
	if current.Entry == nil {
		return pullRequestWakeQueue{Source: source}, 0, nil
	}
	queue, err := decodePullRequestWakeQueue(*current.Entry)
	return queue, current.Entry.ModRevision, err
}

func (service *Service) writePullRequestWakeQueue(
	ctx context.Context, queue pullRequestWakeQueue, conditions []keyvalue.Condition,
) (bool, error) {
	key := queue.Source.key()
	mutation := remove(key)
	if len(queue.Pending) > 0 {
		raw, err := recordcodec.Encode(pullRequestQueueKind, queue)
		if err != nil {
			return false, err
		}
		mutation = put(key, raw)
	}
	result, err := service.repository.store.Transact(ctx, conditions, []keyvalue.Mutation{mutation})
	return result.Succeeded, err
}

func (queue pullRequestWakeQueue) findNumber(number int64) int {
	return slices.IndexFunc(queue.Pending, func(item queuedPullRequestWake) bool { return item.Number == number })
}

func decodePullRequestWakeQueue(entry keyvalue.KeyValue) (pullRequestWakeQueue, error) {
	queue, err := recordcodec.Decode[pullRequestWakeQueue](entry.Value, pullRequestQueueKind)
	if err != nil {
		return pullRequestWakeQueue{}, err
	}
	if !queue.Source.valid() || queue.Source.key() != entry.Key || len(queue.Pending) == 0 ||
		len(queue.Pending) > pullRequestSourceLimit {
		return pullRequestWakeQueue{}, invalidPullRequestWakeQueue()
	}
	seen := make(map[int64]struct{}, len(queue.Pending))
	for _, item := range queue.Pending {
		if item.Number <= 0 || ids.Validate(pullRequestWakeIDKind, item.Marker) != nil {
			return pullRequestWakeQueue{}, invalidPullRequestWakeQueue()
		}
		if _, repeated := seen[item.Number]; repeated {
			return pullRequestWakeQueue{}, invalidPullRequestWakeQueue()
		}
		seen[item.Number] = struct{}{}
	}
	return queue, nil
}

func invalidPullRequestWakeQueue() error {
	return errs.New(errs.KindInternal, "stored GitHub pull request wake queue is invalid")
}

func pullRequestWakeContention() error {
	return errs.New(errs.KindExecutionWriteContention, "GitHub pull request wake queue changed")
}
