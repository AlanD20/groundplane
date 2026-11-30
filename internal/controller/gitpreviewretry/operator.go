// Package gitpreviewretry handles explicit, scoped retry of non-reusable
// preview cleanup attempts. Ordinary native Work retains its own Task Retry.
package gitpreviewretry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewcleanup"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewstatus"
	request "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Operator struct {
	previews    *gitpreview.Repository
	queue       *workqueue.Repository
	status      *gitpreviewstatus.Service
	edge        *gitpreviewcleanup.Edge
	environment *gitpreviewcleanup.PreviewEnvironment
	receipts    *etcd.IdempotencyRepository
	replay      *request.Coordinator
}

func New(store keyvalue.Store, queue *workqueue.Repository, status *gitpreviewstatus.Service,
	edge *gitpreviewcleanup.Edge, environment *gitpreviewcleanup.PreviewEnvironment,
	receipts *etcd.IdempotencyRepository, replay *request.Coordinator,
) (*Operator, error) {
	previews, err := gitpreview.NewRepository(store)
	if err != nil {
		return nil, err
	}
	if queue == nil || status == nil || edge == nil || environment == nil || receipts == nil ||
		replay == nil {
		return nil, errs.New(
			errs.KindInternal,
			"preview cleanup retry requires native authority and replay",
		)
	}
	return &Operator{previews: previews, queue: queue, status: status, edge: edge,
		environment: environment, receipts: receipts, replay: replay}, nil
}

func (operator *Operator) Availability(ctx context.Context, basis gitpreview.Snapshot, at int64) (
	*api.ProjectPreviewCleanupAvailability, error,
) {
	state, _ := basis.State()
	proof, err := operator.capture(ctx, state, at)
	kind, _ := errs.KindOf(err)
	if kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil || proof.Stage == "" {
		return nil, err
	}
	change, err := basis.PrepareExplicitCleanupRetry(proof)
	if err != nil {
		return nil, nil
	}
	keyvalue.ClearMutationValues(change.Mutations)
	return &api.ProjectPreviewCleanupAvailability{
		Revision: basis.Revision(),
		Stage:    string(proof.Stage),
	}, nil
}

func (operator *Operator) ReviewProjectPreviewCleanupRetry(ctx context.Context, projectID string,
	selector api.ProjectPreviewSelector, expected int64,
) (api.ProjectPreviewCleanupReview, error) {
	identity, at, guards, err := operator.status.ResolveProjectPreviewIdentity(
		ctx,
		projectID,
		selector,
	)
	if err != nil {
		return api.ProjectPreviewCleanupReview{}, err
	}
	review, change, err := operator.prepare(ctx, identity, at, expected, guards)
	keyvalue.ClearMutationValues(change.Mutations)
	return review, err
}

func (operator *Operator) prepare(
	ctx context.Context,
	identity gitpreview.Identity,
	at, expected int64,
	guards []keyvalue.Condition,
) (api.ProjectPreviewCleanupReview, workqueue.Change, error) {
	var empty api.ProjectPreviewCleanupReview
	basis, err := operator.previews.ReadAt(ctx, identity, at)
	if err != nil {
		return empty, workqueue.Change{}, err
	}
	state, exists := basis.State()
	if !exists || basis.Revision() != expected || expected <= 0 ||
		state.Phase != gitpreview.PhaseCleanupFailed {
		return empty, workqueue.Change{}, retryChanged()
	}
	proof, err := operator.capture(ctx, state, at)
	if err != nil {
		return empty, workqueue.Change{}, err
	}
	if proof.Stage == "" {
		return empty, workqueue.Change{}, errs.New(
			errs.KindTaskNotRetryable,
			"no conclusively settled cleanup is available for replacement",
		)
	}
	native, err := basis.PrepareExplicitCleanupRetry(proof)
	if err != nil {
		return empty, workqueue.Change{}, err
	}
	change, err := workqueue.JoinChanges(native, workqueue.Change{Conditions: guards})
	if err != nil {
		keyvalue.ClearMutationValues(native.Mutations)
		return empty, workqueue.Change{}, err
	}
	slices.SortFunc(change.Conditions, func(left, right keyvalue.Condition) int {
		return strings.Compare(left.Key, right.Key)
	})
	review := api.ProjectPreviewCleanupReview{
		ProjectPreviewCleanupAvailability: api.ProjectPreviewCleanupAvailability{
			Revision: expected,
			Stage:    string(proof.Stage),
		},
		Generation: state.Generation, Attempt: state.CleanupAttempt + 1, FailedTaskID: state.CleanupFailureTaskID,
	}
	raw, err := json.Marshal(struct {
		ID         string
		Review     api.ProjectPreviewCleanupReview
		Conditions []keyvalue.Condition
	}{identity.PreviewID(), review, change.Conditions})
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return empty, workqueue.Change{}, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(raw)
	review.ReviewID = hex.EncodeToString(digest[:])
	return review, change, nil
}

func (operator *Operator) capture(ctx context.Context, state gitpreview.State, at int64) (
	gitpreview.ExplicitCleanupProof, error,
) {
	var empty gitpreview.ExplicitCleanupProof
	if state.Phase != gitpreview.PhaseCleanupFailed || state.CleanupFailureTaskID == "" {
		return empty, nil
	}
	task, readRevision, err := operator.queue.ReadTask(ctx, state.CleanupFailureTaskID, at)
	if errs.IsNotFound(err) {
		return empty, nil
	}
	if err != nil {
		return empty, err
	}
	if readRevision != at || task.Revision != state.CleanupFailureRevision ||
		task.Task.FinishedAt == nil ||
		task.Task.Outcome == workexecution.Succeeded ||
		task.Task.CollectionStartedAt != nil {
		return empty, nil
	}
	proof, err := operator.edge.PrepareExplicitWithdrawalRetry(ctx, state, task, at)
	if proof.Stage != "" || err != nil {
		return proof, err
	}
	return operator.environment.PrepareExplicitRemovalRetry(ctx, state, task, at)
}

func retryChanged() error {
	return errs.New(errs.KindStateConflict, "preview cleanup changed; inspect and review it again")
}
