package gitpreviewoperator

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"slices"

	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	preset "github.com/AlanD20/groundplane/internal/common/gitpreviewpreset"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const policyRoute = "/projects/{id}/preview/policy"
const maximumReviewID = 4096

func (operator *Operator) ReviewProjectPreviewPolicy(
	ctx context.Context, projectID string, revision int64, draft api.ProjectPreviewPolicyDraft,
) (api.ProjectPreviewPolicyReview, error) {
	plan, err := operator.prepareSave(ctx, projectID, revision, draft)
	if err != nil {
		return api.ProjectPreviewPolicyReview{}, err
	}
	defer keyvalue.ClearMutationValues(plan.change.Mutations)
	evidence, err := operator.reviewEvidence(ctx, projectID, revision, plan)
	if err != nil {
		return api.ProjectPreviewPolicyReview{}, err
	}
	defer evidence.Destroy()
	sealed, err := evidence.DurableRecord()
	if err != nil {
		return api.ProjectPreviewPolicyReview{}, err
	}
	defer clear(sealed.Ciphertext)
	raw, err := json.Marshal(sealed)
	if err != nil {
		return api.ProjectPreviewPolicyReview{}, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(raw)
	reviewID := base64.RawURLEncoding.EncodeToString(raw)
	if len(reviewID) > maximumReviewID {
		return api.ProjectPreviewPolicyReview{}, errs.New(
			errs.KindInternal,
			"Preview review evidence exceeds its limit",
		)
	}
	return api.ProjectPreviewPolicyReview{Policy: plan.public, Revision: revision, ReviewID: reviewID}, nil
}

func (operator *Operator) verifyReview(ctx context.Context, projectID string, revision int64, reviewID string,
	plan policyPlan,
) error {
	if len(reviewID) == 0 || len(reviewID) > maximumReviewID {
		return policyChanged()
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(reviewID)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != reviewID {
		return policyChanged()
	}
	defer clear(raw)
	var sealed idempotencyrecord.ProtectedIntentRecord
	if err := json.Unmarshal(raw, &sealed); err != nil {
		return policyChanged()
	}
	defer clear(sealed.Ciphertext)
	evidence, err := operator.reviewEvidence(ctx, projectID, revision, plan)
	if err != nil {
		return err
	}
	defer evidence.Destroy()
	same, err := operator.coordinator.MatchesDurable(ctx, evidence, sealed)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || !same {
		return policyChanged()
	}
	return nil
}

func (operator *Operator) reviewEvidence(ctx context.Context, projectID string, revision int64,
	plan policyPlan,
) (requestidempotency.ProtectedEvidence, error) {
	conditions := slices.Clone(plan.change.Conditions)
	slices.SortFunc(conditions, func(left, right keyvalue.Condition) int { return cmp.Compare(left.Key, right.Key) })
	// The quoted revision and exact read set make unrelated MVCC revisions
	// immaterial. Policy, preset, scoped Runner, or pool changes fail review.
	raw, err := json.Marshal(struct {
		Policy     policy.Policy        `json:"policy"`
		Preset     preset.Preset        `json:"preset"`
		Inline     bool                 `json:"inline"`
		Conditions []keyvalue.Condition `json:"conditions"`
	}{plan.decision, plan.preset, plan.public.Preset != nil, conditions})
	if err != nil {
		return requestidempotency.ProtectedEvidence{}, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(raw)
	return operator.protect(ctx, projectID, http.MethodPost, policyRoute+"/review", revision, raw)
}

func (operator *Operator) protect(
	ctx context.Context, projectID, method, route string, revision int64, raw []byte,
) (requestidempotency.ProtectedEvidence, error) {
	body := requestidempotency.NoBody()
	if len(raw) > 0 {
		body = requestidempotency.JSONBody(requestidempotency.Object(requestidempotency.Field{
			Name: "request", Value: requestidempotency.String(string(raw)),
		}))
	}
	version, digest, err := requestidempotency.Canonicalize(ctx, requestidempotency.CanonicalIntentV1{
		Method: method, Route: route,
		Scope: requestidempotency.Scope{Kind: requestidempotency.ScopeProject, ID: projectID},
		Path:  []requestidempotency.PathBinding{{Name: "id", Value: projectID}},
		Query: requestidempotency.Object(requestidempotency.Field{
			Name: "expected_revision", Value: requestidempotency.Integer(revision),
		}),
		Body: body,
	})
	if err != nil {
		return requestidempotency.ProtectedEvidence{}, err
	}
	defer digest.Destroy()
	return operator.coordinator.ProtectIntent(ctx, version, digest)
}
