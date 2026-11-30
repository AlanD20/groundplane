package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	api "github.com/AlanD20/groundplane/pkg/api"
)

// The review crosses the same HTTP dispatch and body policy as operator
// mutations, but only a separately keyed Apply can call the write port.
func TestProjectPreviewReviewAndApplyKeepExactAuthority(t *testing.T) {
	const project = "prj_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const policyPath = "/api/v1/projects/" + project + "/preview/policy"
	const key = "preview-review-apply-0001"
	draft := api.ProjectPreviewPolicyDraft{
		ProjectPreviewPolicyRules: api.ProjectPreviewPolicyRules{
			ConnectionScopeKind: "project", ConnectionID: "ghc_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			RepositoryID: 12, BaseRef: "main", HostnameSuffix: "preview.example.com",
			CIDRPool: "10.101.128.0/20", Quota: 32,
			WorkflowID: 44, WorkflowRef: "workflow", WorkflowCommit: strings.Repeat("a", 40),
			Dockerfile: "Dockerfile", BuildContext: ".", RunnerLabel: "preview",
			RuntimeSecretNames: "API_TOKEN\nCACHE_PASSWORD",
		},
		Preset: &api.ProjectPreviewPreset{
			Image: "nginx@" + "sha256:" + strings.Repeat("c", 64), Port: 8080,
			HealthPath: "/", CPUMillicore: 100, MemoryMiB: 64,
		},
	}
	call := func(handler http.Handler, method, path, etag, key string, body any) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest(method, path, nil)
		if body != nil {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			request = httptest.NewRequest(method, path, bytes.NewReader(raw))
			request.Header.Set("Content-Type", "application/json")
		}
		if etag != "" {
			request.Header.Set("If-Match", etag)
		}
		if key != "" {
			request.Header.Set("Idempotency-Key", key)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	inactive := New(nil, nil, Options{}).HTTPHandler()
	if response := call(inactive, http.MethodGet, policyPath, "", "", nil); response.Code != http.StatusServiceUnavailable {
		t.Fatalf("uncomposed preview route returned %d", response.Code)
	}

	operator := &recordingPreviewOperator{policy: draft}
	handler := New(nil, nil, Options{ProjectPreview: operator}).HTTPHandler()
	response := call(handler, http.MethodPost, policyPath+"/review", `"0"`, "", draft)
	if response.Code != http.StatusOK || response.Header().Get("ETag") != `"0"` ||
		operator.project != project || operator.revision != 0 || !reflect.DeepEqual(operator.policy, draft) || operator.applies != 0 {
		t.Fatalf(
			"review did not pass its exact draft and revision: %d %s",
			response.Code,
			response.Body,
		)
	}
	var review api.ProjectPreviewPolicyReview
	if err := json.NewDecoder(response.Body).Decode(&review); err != nil || review.ReviewID == "" {
		t.Fatalf("review could not be used for Apply: %v", err)
	}
	input := api.ProjectPreviewPolicyApply{
		Policy:   review.Policy.Draft(),
		ReviewID: review.ReviewID,
	}
	missing := call(handler, http.MethodPut, policyPath, `"0"`, "", input)
	if missing.Code != http.StatusUnprocessableEntity || operator.applies != 0 {
		t.Fatalf("unkeyed Apply reached the operator: %d", missing.Code)
	}
	applied := call(handler, http.MethodPut, policyPath, `"0"`, key, input)
	if applied.Code != http.StatusOK || operator.applies != 1 || operator.key != key ||
		!reflect.DeepEqual(operator.applied, input) {
		t.Fatalf(
			"Apply did not carry the exact reviewed draft and idempotency key: %d %s",
			applied.Code,
			applied.Body,
		)
	}
}

type recordingPreviewOperator struct {
	ProjectPreviewOperator
	project  string
	revision int64
	policy   api.ProjectPreviewPolicyDraft
	applies  int
	applied  api.ProjectPreviewPolicyApply
	key      string
}

func (operator *recordingPreviewOperator) ReviewProjectPreviewPolicy(
	_ context.Context, project string, revision int64, draft api.ProjectPreviewPolicyDraft,
) (api.ProjectPreviewPolicyReview, error) {
	operator.project, operator.revision, operator.policy = project, revision, draft
	return api.ProjectPreviewPolicyReview{
		Policy: api.ProjectPreviewPolicy{
			ProjectPreviewPolicyRules: draft.ProjectPreviewPolicyRules, Preset: draft.Preset,
			PresetID: "sha256:" + strings.Repeat(
				"b",
				64,
			), InstallationID: 23, ConnectionGeneration: 1,
		},
		Revision: revision,
		ReviewID: "exact-test-review",
	}, nil
}

func (operator *recordingPreviewOperator) ApplyProjectPreviewPolicy(
	_ context.Context,
	project string,
	revision int64,
	input api.ProjectPreviewPolicyApply,
	key string,
) (idempotency.IdempotencyResponse, error) {
	operator.project, operator.revision, operator.applied, operator.key = project, revision, input, key
	operator.applies++
	return idempotency.IdempotencyResponse{
		Status: http.StatusOK, ContentKind: "application/json", Body: []byte(`{"revision":9}`),
	}, nil
}
