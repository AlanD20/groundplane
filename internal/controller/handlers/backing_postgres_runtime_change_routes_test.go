package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

func TestBackingPostgresRuntimeChangeReviewAndProtectedApply(t *testing.T) {
	fixture := &postgresRuntimeChangeHTTPFixture{
		summary: backingservices.PostgresRuntimeChangeReviewSummary{
			Approval: workexecution.Input{SHA256: strings.Repeat("a", 64)}, BackingProjectID: ids.New(ids.KindProject),
			BackingServiceID: ids.New(
				ids.KindService,
			), EnvironmentID: ids.New(ids.KindEnvironment), Mode: backingchange.Direct,
			Maintenance: true, ApplyAvailable: true, ConnectionsReconnectAtCutover: true, RollbackRequiresWriteDecision: true,
			PriorVolumeID: ids.New(ids.KindVolume), CandidateVolumeID: ids.New(ids.KindVolume),
			Config: backingservices.PostgresRuntimeChangeConfigDiff{
				Current: backingservices.PostgresRuntimeChangeConfig{
					Image:       "postgres:16.13-alpine",
					CPUs:        1,
					MemoryBytes: 512 << 20,
				},
				Proposed: backingservices.PostgresRuntimeChangeConfig{
					Image:       "postgres:16.13-alpine",
					CPUs:        0,
					MemoryBytes: 512 << 20,
				},
				Startup: backingservices.PostgresRuntimeStartupDiff{CommandChanged: true},
			},
		},
		response: idempotency.IdempotencyResponse{Status: http.StatusAccepted, ContentKind: "application/json",
			Body: []byte(`{"task_id":"` + ids.New(ids.KindTask) + `","status":"accepted"}`)},
	}
	path := "/api/v1/backing-services/" + fixture.summary.BackingProjectID + "/runtime-changes"
	server := New(nil, nil, Options{BackingPostgresRuntimeChange: fixture})
	response := callInstanceRestoreRoute(server, path+"/review", "", `{"maintenance":true,"cpus":0,"command":[]}`)
	var review apiTypes.BackingPostgresRuntimeChangeReview
	seen := fixture.seenReview
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &review) != nil ||
		review.ReviewID != seen.ReviewID || ids.Validate(ids.KindPlan, review.ReviewID) != nil ||
		review.EnvironmentID != fixture.summary.EnvironmentID || review.BackingProjectID != seen.ProjectID ||
		review.ApprovalSHA256 != fixture.summary.Approval.SHA256 || !review.ApplyAvailable ||
		review.Config.Current.CPUs != 1 || !review.Config.Startup.CommandChanged || review.AffectedConsumers == nil ||
		!seen.Maintenance || seen.Settings.CPUs == nil || *seen.Settings.CPUs != 0 ||
		seen.Settings.Command == nil || len(*seen.Settings.Command) != 0 || seen.Settings.Image != nil || seen.Settings.Memory != nil {
		t.Fatalf("runtime review lost exact scope, config or authored settings: %d %s", response.Code, response.Body)
	}
	response = callInstanceRestoreRoute(server, path+"/review", "", `{"maintenance":true}`)
	if response.Code != http.StatusOK || fixture.seenReview.Settings.Command != nil ||
		fixture.seenReview.Settings.CPUs != nil {
		t.Fatalf("runtime review changed omitted settings: %d %s", response.Code, response.Body)
	}
	after := ids.New(ids.KindTask)
	base := `{"review_id":"` + review.ReviewID + `","approval_sha256":"` + review.ApprovalSHA256 + `","after":["` + after + `"]`
	valid := base + `,"maintenance":true,"command":[]}`
	const key = "test-runtime-change-123"
	for _, invalid := range []struct {
		body, key string
		status    int
	}{
		{body: valid, status: http.StatusUnprocessableEntity},
		{body: base + "}", key: key, status: http.StatusUnprocessableEntity},
		{body: base + `,"maintenance":null}`, key: key, status: http.StatusBadRequest},
		{body: base + `,"maintenance":true,"command":null}`, key: key, status: http.StatusBadRequest},
		{body: base + `,"maintenance":true,"command":[null]}`, key: key, status: http.StatusBadRequest},
		{body: base + `,"maintenance":true,"Maintenance":false}`, key: key, status: http.StatusBadRequest},
		{body: base + `,"maintenance":true,"maintenance":false}`, key: key, status: http.StatusBadRequest},
	} {
		response := callInstanceRestoreRoute(server, path, invalid.key, invalid.body)
		if response.Code != invalid.status || fixture.applyCalls != 0 {
			t.Fatalf("runtime apply accepted an invalid protected body: %d %s", response.Code, response.Body)
		}
	}
	duplicate := httptest.NewRequest(http.MethodPost, path, strings.NewReader(valid))
	duplicate.Header.Set("Content-Type", "application/json")
	duplicate.Header.Add("Idempotency-Key", key)
	duplicate.Header.Add("Idempotency-Key", "different-runtime-change-key")
	response = httptest.NewRecorder()
	server.HTTPHandler().ServeHTTP(response, duplicate)
	if response.Code != http.StatusUnprocessableEntity || fixture.applyCalls != 0 {
		t.Fatalf("runtime apply accepted duplicate idempotency keys: %d %s", response.Code, response.Body)
	}
	response = callInstanceRestoreRoute(server, path, key, valid)
	applied := fixture.seenApply
	if response.Code != http.StatusAccepted || !bytes.Equal(response.Body.Bytes(), fixture.response.Body) ||
		fixture.applyCalls != 1 ||
		fixture.key != key ||
		applied.BackingProjectID != fixture.summary.BackingProjectID ||
		applied.Approval != (workexecution.Input{ID: review.ReviewID, SHA256: review.ApprovalSHA256}) ||
		!applied.Maintenance ||
		applied.Settings.Command == nil ||
		len(*applied.Settings.Command) != 0 ||
		!slices.Equal(applied.After, []string{after}) {
		t.Fatalf("runtime apply lost approval or authored settings: %d %s", response.Code, response.Body)
	}
	unconfigured := New(nil, nil, Options{})
	response = callInstanceRestoreRoute(unconfigured, path, key, valid)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured runtime apply: %d %s", response.Code, response.Body)
	}
}

type postgresRuntimeChangeHTTPFixture struct {
	summary    backingservices.PostgresRuntimeChangeReviewSummary
	seenReview backingservices.PostgresRuntimeChangeReviewRequest
	seenApply  backingservices.PostgresRuntimeChangeApplyRequest
	response   idempotency.IdempotencyResponse
	key        string
	applyCalls int
}

func (fixture *postgresRuntimeChangeHTTPFixture) Review(
	_ context.Context,
	request backingservices.PostgresRuntimeChangeReviewRequest,
) (
	backingservices.PostgresRuntimeChangeReviewSummary, error,
) {
	fixture.seenReview = request
	result := fixture.summary
	result.Approval.ID = request.ReviewID
	return result, nil
}

func (fixture *postgresRuntimeChangeHTTPFixture) Apply(
	_ context.Context,
	key string,
	request backingservices.PostgresRuntimeChangeApplyRequest,
) (
	idempotency.IdempotencyResponse, error,
) {
	fixture.key, fixture.seenApply = key, request
	fixture.applyCalls++
	return fixture.response, nil
}

func (*postgresRuntimeChangeHTTPFixture) RuntimeSettings(
	context.Context, string,
) (backingservices.SavedPostgresRuntimeSettings, error) {
	return backingservices.SavedPostgresRuntimeSettings{}, nil
}

func (*postgresRuntimeChangeHTTPFixture) SaveRuntimeSettings(
	context.Context, string, string, string, *backingservices.PostgresRuntimeChangeSettings,
) (idempotency.IdempotencyResponse, error) {
	return idempotency.IdempotencyResponse{}, nil
}
