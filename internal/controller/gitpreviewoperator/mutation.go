package gitpreviewoperator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (operator *Operator) ApplyProjectPreviewPolicy(ctx context.Context, projectID string, revision int64,
	input api.ProjectPreviewPolicyApply, key string,
) (idempotencyrecord.IdempotencyResponse, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(raw)
	return operator.mutate(ctx, projectID, http.MethodPut, key, revision, raw,
		func() (api.ProjectPreviewPolicyState, workqueue.Change, error) {
			plan, err := operator.prepareSave(ctx, projectID, revision, input.Policy)
			if err != nil {
				return api.ProjectPreviewPolicyState{}, workqueue.Change{}, err
			}
			if !matchesReviewedDraft(input.Policy, plan.public.Draft()) {
				keyvalue.ClearMutationValues(plan.change.Mutations)
				return api.ProjectPreviewPolicyState{}, workqueue.Change{}, policyChanged()
			}
			if err := operator.verifyReview(ctx, projectID, revision, input.ReviewID, plan); err != nil {
				keyvalue.ClearMutationValues(plan.change.Mutations)
				return api.ProjectPreviewPolicyState{}, workqueue.Change{}, err
			}
			return api.ProjectPreviewPolicyState{Policy: &plan.public}, plan.change, nil
		})
}

func matchesReviewedDraft(input, reviewed api.ProjectPreviewPolicyDraft) bool {
	if input.ProjectPreviewPolicyRules != reviewed.ProjectPreviewPolicyRules || input.PresetID != reviewed.PresetID {
		return false
	}
	if input.Preset == nil || reviewed.Preset == nil {
		return input.Preset == reviewed.Preset
	}
	return *input.Preset == *reviewed.Preset
}

func (operator *Operator) DisableProjectPreviewPolicy(
	ctx context.Context, projectID string, revision int64, key string,
) (idempotencyrecord.IdempotencyResponse, error) {
	return operator.mutate(ctx, projectID, http.MethodDelete, key, revision, nil,
		func() (api.ProjectPreviewPolicyState, workqueue.Change, error) {
			change, err := operator.prepareDisable(ctx, projectID, revision)
			return api.ProjectPreviewPolicyState{}, change, err
		})
}

func (operator *Operator) prepareDisable(
	ctx context.Context,
	projectID string,
	revision int64,
) (workqueue.Change, error) {
	owner, err := operator.project(ctx, projectID)
	if err != nil {
		return workqueue.Change{}, err
	}
	snapshot, err := operator.policies.Lookup(ctx, projectID, owner.readRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !snapshot.Found() || snapshot.Revision != revision || snapshot.Policy.TenantID != owner.tenantID {
		return workqueue.Change{}, policyChanged()
	}
	disabled, err := operator.policies.PrepareRemoveAt(ctx, projectID, revision, owner.readRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(disabled.Mutations)
	pool, err := operator.pools.PreparePreviewPoolDisable(
		ctx, owner.tenantID, projectID, snapshot.Policy.CIDRPool, owner.readRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(pool.Mutations)
	joined, err := workqueue.JoinChanges(
		workqueue.Change{Conditions: owner.guards},
		workqueue.Change{Conditions: disabled.Conditions, Mutations: disabled.Mutations},
		pool,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, nil
}

func (operator *Operator) mutate(ctx context.Context, projectID, method, key string, revision int64, raw []byte,
	prepare func() (api.ProjectPreviewPolicyState, workqueue.Change, error),
) (idempotencyrecord.IdempotencyResponse, error) {
	locator := idempotencyrecord.IdempotencyLocator{
		ScopeKind: idempotencyrecord.IdempotencyScopeProject, ScopeID: projectID,
		Method: method, Route: policyRoute, Key: key,
	}
	if err := idempotencyrecord.ValidateIdempotencyLocator(locator); err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	evidence, err := operator.protect(ctx, projectID, method, policyRoute, revision, raw)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	defer evidence.Destroy()
	if response, found, err := operator.readReplay(ctx, locator, evidence, 0); err != nil || found {
		return response, err
	}
	state, change, err := prepare()
	if err != nil {
		// Equal requests may race between the initial replay read and capture.
		if response, found, replayErr := operator.readReplay(ctx, locator, evidence, 0); found {
			return response, replayErr
		}
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	return operator.commit(ctx, locator, evidence, state, change)
}

func (operator *Operator) commit(
	ctx context.Context, locator idempotencyrecord.IdempotencyLocator, evidence requestidempotency.ProtectedEvidence,
	state api.ProjectPreviewPolicyState, change workqueue.Change,
) (idempotencyrecord.IdempotencyResponse, error) {
	durable, err := evidence.DurableRecord()
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	defer clear(durable.Ciphertext)
	response := idempotencyrecord.IdempotencyResponse{Status: http.StatusNoContent, ContentKind: "none"}
	if locator.Method == http.MethodPut {
		body, err := json.Marshal(state)
		if err != nil {
			return idempotencyrecord.IdempotencyResponse{}, errs.Wrap(errs.KindInternal, err)
		}
		defer clear(body)
		response = idempotencyrecord.IdempotencyResponse{
			Status:      http.StatusOK,
			ContentKind: "application/json",
			Body:        body,
		}
	}
	marker, err := idempotencyrecord.NewCompletedDirectIdempotencyMarker(locator, durable, response, time.Now().UTC())
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	plan, err := etcd.NewIdempotencyMutationPlan(
		change.Conditions, change.Mutations, func(int64, []*keyvalue.KeyValue) error { return policyChanged() },
	)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	result, err := operator.replays.Apply(ctx, marker, plan)
	if err != nil {
		kind, _ := errs.KindOf(err)
		if ctx.Err() == nil && (kind == errs.KindStorageUnavailable || errors.Is(err, context.DeadlineExceeded)) {
			readContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			response, found, readErr := operator.readReplay(readContext, locator, evidence, 0)
			if callerErr := ctx.Err(); callerErr != nil {
				return idempotencyrecord.IdempotencyResponse{}, callerErr
			}
			if found {
				return response, readErr
			}
		}
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	resolved, err := operator.coordinator.ResolveKnown(ctx, evidence, result)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, err
	}
	if resolved.Kind == requestidempotency.ResolutionApplied {
		return withPolicyRevision(response, locator.Method, result.Revision())
	}
	response, found, err := operator.readReplay(ctx, locator, evidence, result.Revision())
	if err == nil && !found {
		err = errs.New(errs.KindInternal, "Preview policy replay receipt is unavailable")
	}
	return response, err
}

func (operator *Operator) readReplay(ctx context.Context, locator idempotencyrecord.IdempotencyLocator,
	evidence requestidempotency.ProtectedEvidence, revision int64,
) (idempotencyrecord.IdempotencyResponse, bool, error) {
	var stored *etcd.IdempotencyEvidence
	var err error
	if revision == 0 {
		stored, err = operator.replays.Read(ctx, locator)
	} else {
		stored, err = operator.replays.ReadAtRevision(ctx, locator, revision)
	}
	if err != nil || stored == nil {
		return idempotencyrecord.IdempotencyResponse{}, false, err
	}
	marker, err := stored.Marker()
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, true, err
	}
	resolved, err := operator.coordinator.ResolveMarker(ctx, evidence, marker)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, true, err
	}
	response, err := withPolicyRevision(resolved.Response, locator.Method, stored.Revision())
	return response, true, err
}

func withPolicyRevision(response idempotencyrecord.IdempotencyResponse, method string, revision int64) (
	idempotencyrecord.IdempotencyResponse, error,
) {
	// The standard synchronous delete receipt proves withdrawal. The preview
	// API projects it as its empty, revision-zero policy state.
	if method == http.MethodDelete && revision > 0 && response.Status == http.StatusNoContent &&
		response.ContentKind == "none" && len(response.Body) == 0 {
		return idempotencyrecord.IdempotencyResponse{
			Status: http.StatusOK, ContentKind: "application/json", Body: []byte(`{"revision":0}`),
		}, nil
	}
	var state api.ProjectPreviewPolicyState
	if method != http.MethodPut || revision <= 0 || response.Status != http.StatusOK ||
		json.Unmarshal(response.Body, &state) != nil || state.Policy == nil || state.Revision != 0 {
		return idempotencyrecord.IdempotencyResponse{}, errs.New(errs.KindInternal, "Preview policy receipt is invalid")
	}
	state.Revision = revision
	body, err := json.Marshal(state)
	if err != nil {
		return idempotencyrecord.IdempotencyResponse{}, errs.Wrap(errs.KindInternal, err)
	}
	response.Body = body
	return response, nil
}
