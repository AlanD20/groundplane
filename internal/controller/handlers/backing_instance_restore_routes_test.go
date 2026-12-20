package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestBackingInstanceRestoreReviewAndProtectedApply(t *testing.T) {
	fixture := &instanceRestoreRoutesFixture{
		project: ids.New(ids.KindProject), point: ids.New(ids.KindRecoveryPoint), reviewID: ids.New(ids.KindPlan),
		digest: strings.Repeat("a", 64), runtime: []byte("private compose runtime"),
		response: idempotency.IdempotencyResponse{Status: http.StatusAccepted, ContentKind: "application/json",
			Body: []byte(`{"task_id":"` + ids.New(ids.KindTask) + `"}`)},
	}
	server := New(nil, nil, Options{BackingInstanceRestore: BackingInstanceRestoreOptions{
		Review: fixture, Apply: fixture, Ready: fixture.ready,
	}})
	route := "/api/v1/backing-services/" + fixture.project + "/restores"
	reviewBody := `{"recovery_point_id":"` + fixture.point + `"}`
	response := callInstanceRestoreRoute(server, route+"/review", "", reviewBody)
	var review apiTypes.BackingInstanceRestoreReview
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &review) != nil ||
		review.BackingProjectID != fixture.project || review.RecoveryPointID != fixture.point ||
		review.ReviewID != fixture.reviewID || review.ApprovalSHA256 != fixture.digest || review.Mode != "direct" ||
		review.AffectedConsumers == nil || !review.Maintenance || bytes.Contains(response.Body.Bytes(), []byte("private compose runtime")) ||
		fixture.reviewCalls != 1 || fixture.readinessCalls != 1 || fixture.applyCalls != 0 {
		t.Fatalf("read-only sanitized review: status %d, body %s, calls %d/%d/%d", response.Code, response.Body,
			fixture.reviewCalls, fixture.readinessCalls, fixture.applyCalls)
	}
	after := ids.New(ids.KindTask)
	applyBody := `{"recovery_point_id":"` + review.RecoveryPointID + `","review_id":"` + review.ReviewID +
		`","approval_sha256":"` + review.ApprovalSHA256 + `","after":["` + after + `"]}`
	const key = "instance-restore-0001"
	for _, invalid := range []struct {
		path, key, body string
		status          int
	}{
		{route, "", applyBody, http.StatusUnprocessableEntity},
		{route + "?after=" + after, key, applyBody, http.StatusBadRequest},
		{route, key, strings.Replace(applyBody, review.ApprovalSHA256, "invalid", 1), http.StatusUnprocessableEntity},
	} {
		response := callInstanceRestoreRoute(server, invalid.path, invalid.key, invalid.body)
		if response.Code != invalid.status || fixture.applyCalls != 0 {
			t.Fatalf(
				"invalid restore Apply was not rejected before service: status %d, body %s",
				response.Code,
				response.Body,
			)
		}
	}
	response = callInstanceRestoreRoute(server, route, key, applyBody)
	if response.Code != http.StatusAccepted || !bytes.Equal(response.Body.Bytes(), fixture.response.Body) ||
		fixture.applyCalls != 1 ||
		fixture.key != key ||
		fixture.applied.BackingProjectID != fixture.project ||
		fixture.applied.RecoveryPointID != fixture.point ||
		fixture.applied.Approval != (workexecution.Input{ID: fixture.reviewID, SHA256: fixture.digest}) ||
		len(fixture.applied.After) != 1 ||
		fixture.applied.After[0] != after {
		t.Fatalf("restore Apply lost its protected scope, prerequisites or response: status %d body %s input %#v",
			response.Code, response.Body, fixture.applied)
	}
}

func TestBackingInstanceRestoreReviewRequiresConfiguredReadyExecutor(t *testing.T) {
	fixture := &instanceRestoreRoutesFixture{project: ids.New(ids.KindProject), point: ids.New(ids.KindRecoveryPoint)}
	route := "/api/v1/backing-services/" + fixture.project + "/restores/review"
	body := `{"recovery_point_id":"` + fixture.point + `"}`
	options := BackingInstanceRestoreOptions{Review: fixture, Apply: fixture}
	response := callInstanceRestoreRoute(New(nil, nil, Options{BackingInstanceRestore: options}), route, "", body)
	if response.Code != http.StatusServiceUnavailable || fixture.reviewCalls != 0 {
		t.Fatalf("partially configured handler advertised review: status %d body %s", response.Code, response.Body)
	}
	fixture.readyErr = errs.New(errs.KindRequestUnavailable, "Restore executor is unavailable")
	options.Ready = fixture.ready
	response = callInstanceRestoreRoute(New(nil, nil, Options{BackingInstanceRestore: options}), route, "", body)
	if response.Code != http.StatusServiceUnavailable || fixture.readinessCalls != 1 || fixture.applyCalls != 0 {
		t.Fatalf("unready executor advertised review: status %d body %s", response.Code, response.Body)
	}
}

func callInstanceRestoreRoute(server *Server, path, key, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	response := httptest.NewRecorder()
	server.HTTPHandler().ServeHTTP(response, request)
	return response
}

type instanceRestoreRoutesFixture struct {
	project, point, reviewID, digest, key   string
	runtime                                 []byte
	response                                idempotency.IdempotencyResponse
	applied                                 backingservices.InstanceRestoreApplyRequest
	readyErr                                error
	reviewCalls, readinessCalls, applyCalls int
}

func (fixture *instanceRestoreRoutesFixture) Review(
	_ context.Context,
	request backingservices.InstanceRestoreReviewRequest,
) (
	backingservices.PreparedInstanceRestoreReview, error,
) {
	fixture.reviewCalls++
	if request.BackingProjectID != fixture.project || request.RecoveryPointID != fixture.point ||
		request.UsesOldIdentity ||
		request.ReviewID != "" {
		return backingservices.PreparedInstanceRestoreReview{}, errs.New(errs.KindStateConflict, "Review scope differs")
	}
	return backingservices.PreparedInstanceRestoreReview{
		Summary: backingservices.InstanceRestoreReviewSummary{
			ReviewID:         fixture.reviewID,
			ApprovalSHA256:   fixture.digest,
			BackingProjectID: fixture.project,
			RecoveryPointID:  fixture.point,
			Mode:             backingchange.Direct,
			Maintenance:      true,
		},
		Plan:    backingchange.Plan{BackingProject: fixture.project, Mode: backingchange.Direct},
		Runtime: bytes.Clone(fixture.runtime),
	}, nil
}

func (fixture *instanceRestoreRoutesFixture) ready(
	_ context.Context,
	review backingservices.PreparedInstanceRestoreReview,
) ([]keyvalue.Condition, error) {
	plan := review.Plan
	fixture.readinessCalls++
	if plan.BackingProject != fixture.project || plan.Mode != backingchange.Direct {
		return nil, errs.New(errs.KindStateConflict, "Readiness scope differs")
	}
	return nil, fixture.readyErr
}

func (fixture *instanceRestoreRoutesFixture) Apply(
	_ context.Context,
	key string,
	request backingservices.InstanceRestoreApplyRequest,
) (
	idempotency.IdempotencyResponse, error,
) {
	fixture.applyCalls++
	fixture.key, fixture.applied = key, request
	return fixture.response, nil
}
