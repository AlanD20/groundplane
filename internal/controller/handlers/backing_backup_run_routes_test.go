package handlers

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	testidempotency "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

const (
	backingRunTestProjectID = "prj_01AAAAAAAAAAAAAAAAAAAAAAAA"
	backingRunTestPath      = "/api/v1/backing-services/" + backingRunTestProjectID + "/backups"
	backingRunTestTaskID    = "task_01BBBBBBBBBBBBBBBBBBBBBBBB"
	backingRunTestKey       = "backing-backup-001"
)

func TestBackingBackupRunRouteAcceptsProjectScopedScheduling(t *testing.T) {
	service := &backingBackupRunRouteFixture{
		response: testidempotency.IdempotencyResponse{
			Status: http.StatusAccepted, ContentKind: "application/json",
			Body: []byte(`{ "task_id" : "` + backingRunTestTaskID + `" }`),
		},
	}
	server := New(nil, nil, Options{BackupRuns: service})
	for _, test := range []struct {
		body  string
		after []string
	}{
		{},
		{body: `{"after":["` + backingRunTestTaskID + `"]}`, after: []string{backingRunTestTaskID}},
	} {
		response := httptest.NewRecorder()
		server.HTTPHandler().
			ServeHTTP(response, backingBackupRunTestRequest(backingRunTestPath, backingRunTestKey, test.body))
		if response.Code != http.StatusAccepted ||
			response.Header().Get("Content-Type") != service.response.ContentKind ||
			!bytes.Equal(response.Body.Bytes(), service.response.Body) {
			t.Fatalf(
				"POST status/content type/body = %d, %q, %q",
				response.Code,
				response.Header().Get("Content-Type"),
				response.Body.String(),
			)
		}
		if service.project != backingRunTestProjectID || service.key != backingRunTestKey ||
			!slices.Equal(service.after, test.after) {
			t.Fatalf("POST scoped project/key/after = %q, %q, %#v", service.project, service.key, service.after)
		}
	}
	if service.backingCalls != 2 || service.environmentCalls != 0 {
		t.Fatalf(
			"POST dispatched %d Backing calls and %d Environment calls",
			service.backingCalls,
			service.environmentCalls,
		)
	}
}

func TestBackingBackupRunRouteRejectsInvalidScopeOrScheduling(t *testing.T) {
	service := &backingBackupRunRouteFixture{}
	server := New(nil, nil, Options{BackupRuns: service})
	for _, test := range []struct {
		path   string
		key    string
		body   string
		status int
	}{
		{backingRunTestPath, "", "", http.StatusUnprocessableEntity},
		{backingRunTestPath + "?after=" + backingRunTestTaskID, backingRunTestKey, "", http.StatusBadRequest},
		{"/api/v1/backing-services/env_01AAAAAAAAAAAAAAAAAAAAAAAA/backups", backingRunTestKey, "", http.StatusUnprocessableEntity},
		{backingRunTestPath, backingRunTestKey, `{"after":["` + backingRunTestTaskID + `","` + backingRunTestTaskID + `"]}`, http.StatusUnprocessableEntity},
	} {
		response := httptest.NewRecorder()
		server.HTTPHandler().ServeHTTP(response, backingBackupRunTestRequest(test.path, test.key, test.body))
		if response.Code != test.status {
			t.Errorf(
				"path %q body %q: status = %d, want %d, response %s",
				test.path,
				test.body,
				response.Code,
				test.status,
				response.Body,
			)
		}
	}
	if service.backingCalls != 0 || service.environmentCalls != 0 {
		t.Fatalf("invalid request reached the service: %#v", service)
	}
}

func backingBackupRunTestRequest(path, key, body string) *http.Request {
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	return request
}

type backingBackupRunRouteFixture struct {
	project          string
	key              string
	after            []string
	response         testidempotency.IdempotencyResponse
	backingCalls     int
	environmentCalls int
}

func (service *backingBackupRunRouteFixture) RunBackingBackup(
	_ context.Context, project, key string, input apiTypes.TaskRunAfterRequest,
) (testidempotency.IdempotencyResponse, error) {
	service.project, service.key, service.after = project, key, input.After
	service.backingCalls++
	return service.response, nil
}

func (service *backingBackupRunRouteFixture) RunBackup(
	context.Context, string, string, apiTypes.TaskRunAfterRequest, ...int64,
) (testidempotency.IdempotencyResponse, error) {
	service.environmentCalls++
	return service.response, nil
}
