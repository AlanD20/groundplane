package handlers

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestGitGroupReviewAndStartUseExactScopeAndOrderedSources(t *testing.T) {
	env, group, run := ids.New(ids.KindEnvironment), ids.New(ids.KindReleaseGroup), ids.New(ids.KindOperation)
	a, b := ids.New(ids.KindService), ids.New(ids.KindService)
	token := "sha256:" + strings.Repeat("a", 64)
	sources := []api.GitGroupReviewedSource{
		{ServiceID: a, Commit: strings.Repeat("b", 40)}, {ServiceID: b, Commit: strings.Repeat("c", 40)},
	}
	operator := &gitGroupBoundary{runID: run, token: token, sources: sources}
	server := New(nil, slog.New(slog.NewTextHandler(io.Discard, nil)), Options{GitGroupRuns: operator})
	path := "/api/v1/environments/" + env + "/release-groups/" + group + "/git-runs"
	reviewRequest := httptest.NewRequest(http.MethodPost, path+"/review", strings.NewReader("{}"))
	reviewRequest.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	server.HTTPHandler().ServeHTTP(response, reviewRequest)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), token) ||
		operator.env != env || operator.group != group {
		t.Fatalf("review did not return exact scoped plan: %d %s", response.Code, response.Body.String())
	}
	body, err := json.Marshal(api.GitGroupRunStart{Sources: sources, ReviewID: token})
	if err != nil {
		t.Fatal(err)
	}
	post := func(keys ...string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(string(body)))
		request.Header.Set("Content-Type", "application/json")
		for _, key := range keys {
			request.Header.Add("Idempotency-Key", key)
		}
		response := httptest.NewRecorder()
		server.HTTPHandler().ServeHTTP(response, request)
		return response
	}
	const key = "exact-reviewed-group-run"
	response = post(key, key)
	if response.Code != http.StatusUnprocessableEntity || operator.key != "" {
		t.Fatalf("duplicate idempotency key reached operator: %d %s", response.Code, response.Body.String())
	}
	response = post(key)
	if response.Code != http.StatusAccepted || operator.key != key ||
		operator.review.ReviewID != token || !reflect.DeepEqual(operator.review.Sources, sources) ||
		!strings.Contains(response.Body.String(), run) {
		t.Fatalf("start did not carry the reviewed intent: %d %s %+v", response.Code, response.Body.String(), operator)
	}
}

type gitGroupBoundary struct {
	GitGroupRunOperator
	env, group, key, runID, token string
	sources                       []api.GitGroupReviewedSource
	review                        api.GitGroupRunStart
}

func (operator *gitGroupBoundary) Review(_ context.Context, env, group string, _ api.GitGroupRunSelection) (
	api.GitGroupRunReview, error,
) {
	operator.env, operator.group = env, group
	review := api.GitGroupRunReview{EnvironmentID: env, GroupID: group, ReviewID: operator.token,
		GroupRevision: 10, DesiredRevision: 11, Sources: make([]api.GitGroupReviewSource, len(operator.sources))}
	for index, source := range operator.sources {
		review.Sources[index] = api.GitGroupReviewSource{
			GitGroupReviewedSource: source,
			BindingRevision:        12,
		}
	}
	return review, nil
}

func (operator *gitGroupBoundary) Start(
	_ context.Context,
	env, group string,
	request api.GitGroupRunStart,
	key string,
) (
	api.GitGroupRunAccepted, error,
) {
	operator.env, operator.group, operator.review, operator.key = env, group, request, key
	return api.GitGroupRunAccepted{ID: operator.runID, EnvironmentID: env, GroupID: group}, nil
}
