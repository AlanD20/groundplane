package gitpreviewretry

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	request "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const route = "/projects/{id}/preview/pull-requests/{number}/cleanup-retry"

func (operator *Operator) RetryProjectPreviewCleanup(
	ctx context.Context,
	projectID string,
	selector api.ProjectPreviewSelector,
	expected int64,
	input api.ProjectPreviewCleanupRetryRequest,
	key string,
) (idempotency.IdempotencyResponse, error) {
	var empty idempotency.IdempotencyResponse
	identity, at, guards, err := operator.status.ResolveProjectPreviewIdentity(
		ctx,
		projectID,
		selector,
	)
	if err != nil {
		return empty, err
	}
	locator := idempotency.IdempotencyLocator{
		ScopeKind: idempotency.IdempotencyScopeProject, ScopeID: projectID, Method: http.MethodPost, Route: route, Key: key,
	}
	if err := idempotency.ValidateIdempotencyLocator(locator); err != nil {
		return empty, err
	}
	version, digest, err := request.Canonicalize(ctx, request.CanonicalIntentV1{
		Method: http.MethodPost, Route: route, Scope: request.Scope{Kind: request.ScopeProject, ID: projectID},
		Path: []request.PathBinding{{Name: "id", Value: projectID}, {
			Name: "number", Value: strconv.FormatInt(selector.PullRequestNumber, 10),
		}},
		Query: request.Object(
			request.Field{
				Name:  "connection_scope_kind",
				Value: request.String(selector.ConnectionScopeKind),
			},
			request.Field{Name: "connection_id", Value: request.String(selector.ConnectionID)},
			request.Field{Name: "installation_id", Value: request.Integer(selector.InstallationID)},
			request.Field{Name: "repository_id", Value: request.Integer(selector.RepositoryID)},
		),
		Body: request.JSONBody(request.Object(
			request.Field{Name: "expected_revision", Value: request.Integer(expected)},
			request.Field{Name: "review_id", Value: request.String(input.ReviewID)},
		)),
	})
	if err != nil {
		return empty, err
	}
	defer digest.Destroy()
	evidence, err := operator.replay.ProtectIntent(ctx, version, digest)
	if err != nil {
		return empty, err
	}
	defer evidence.Destroy()
	if resolved, found, err := operator.replay.ResolveExisting(ctx, operator.receipts, locator, evidence); err != nil ||
		found {
		return resolved.Response, err
	}
	review, change, err := operator.prepare(ctx, identity, at, expected, guards)
	if err != nil {
		if resolved, found, replayErr := operator.replay.ResolveExisting(ctx, operator.receipts, locator, evidence); found {
			return resolved.Response, replayErr
		}
		return empty, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	if input.ReviewID != review.ReviewID {
		return empty, retryChanged()
	}
	return operator.commit(ctx, locator, evidence, review, change)
}

func (operator *Operator) commit(
	ctx context.Context,
	locator idempotency.IdempotencyLocator,
	evidence request.ProtectedEvidence,
	review api.ProjectPreviewCleanupReview,
	change workqueue.Change,
) (idempotency.IdempotencyResponse, error) {
	var empty idempotency.IdempotencyResponse
	durable, err := evidence.DurableRecord()
	if err != nil {
		return empty, err
	}
	defer clear(durable.Ciphertext)
	body, err := json.Marshal(
		api.ProjectPreviewCleanupRetryReceipt{
			Generation: review.Generation,
			Attempt:    review.Attempt,
		},
	)
	if err != nil {
		return empty, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(body)
	response := idempotency.IdempotencyResponse{
		Status:      http.StatusOK,
		ContentKind: "application/json",
		Body:        body,
	}
	marker, err := idempotency.NewCompletedDirectIdempotencyMarker(
		locator,
		durable,
		response,
		time.Now().UTC(),
	)
	if err != nil {
		return empty, err
	}
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	plan, err := etcd.NewIdempotencyMutationPlan(
		change.Conditions,
		change.Mutations,
		func(int64, []*keyvalue.KeyValue) error { return retryChanged() },
	)
	if err != nil {
		return empty, err
	}
	result, applyErr := operator.receipts.Apply(ctx, marker, plan)
	var resolved request.Resolution
	if applyErr != nil {
		if !errs.IsRetryable(applyErr) && ctx.Err() == nil {
			return empty, applyErr
		}
		resolved, err = operator.replay.ResolveUnknown(
			ctx,
			operator.receipts,
			locator,
			evidence,
			applyErr,
		)
	} else {
		resolved, err = operator.replay.ResolveKnown(ctx, evidence, result)
	}
	if err != nil {
		return empty, err
	}
	switch resolved.Kind {
	case request.ResolutionApplied:
		return request.CloneResponse(response), nil
	case request.ResolutionReplay:
		return request.CloneResponse(resolved.Response), nil
	default:
		return empty, errs.New(errs.KindInternal, "preview cleanup retry receipt is inconsistent")
	}
}
