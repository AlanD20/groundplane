package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	backingPolicyTestProjectID = "prj_01AAAAAAAAAAAAAAAAAAAAAAAA"
	backingPolicyTestPath      = "/api/v1/backing-services/" + backingPolicyTestProjectID + "/backup-policy"
	backingPolicyTestKey       = "backing-policy-001"
)

func TestBackingBackupPolicyRoutesPreserveScopedProtectedResponse(t *testing.T) {
	service := &backingBackupPolicyRouteFixture{
		representation: []byte(`{ "source_id" : "spt_01BBBBBBBBBBBBBBBBBBBBBBBB", "enabled" : true }`),
	}
	server := New(nil, nil, Options{BackingBackupPolicies: service})
	read := httptest.NewRecorder()
	server.HTTPHandler().ServeHTTP(read, httptest.NewRequest(http.MethodGet, backingPolicyTestPath, nil))
	var policy apiTypes.BackingBackupPolicy
	if read.Code != http.StatusOK || json.Unmarshal(read.Body.Bytes(), &policy) != nil || policy.Enabled ||
		service.readProject != backingPolicyTestProjectID {
		t.Fatalf("GET status/body/project = %d, %q, %q", read.Code, read.Body.String(), service.readProject)
	}
	put := backingBackupPolicyTestRequest(
		backingPolicyTestPath,
		backingPolicyTestKey,
		`{"enabled":true,"frequency":"30 3 * * *","keep":3,"encryption":"age","connector_id":"con_01CCCCCCCCCCCCCCCCCCCCCCCC"}`,
	)
	configured := httptest.NewRecorder()
	server.HTTPHandler().ServeHTTP(configured, put)
	if configured.Code != http.StatusOK || !bytes.Equal(configured.Body.Bytes(), service.representation) {
		t.Fatalf("PUT status/representation = %d, %q", configured.Code, configured.Body.String())
	}
	if service.writeProject != backingPolicyTestProjectID || service.key != backingPolicyTestKey ||
		service.input.Encryption != apiTypes.BackupEncryptionAge || service.input.Keep != 3 || !service.input.Enabled {
		t.Fatalf("PUT bound to project %q, key %q, input %#v", service.writeProject, service.key, service.input)
	}
	service.representation = []byte(`{"enabled":false,"next_run_at":null}`)
	cleared := httptest.NewRecorder()
	server.HTTPHandler().
		ServeHTTP(cleared, backingBackupPolicyTestRequest(backingPolicyTestPath, "backing-policy-002", `{"enabled":false}`))
	if cleared.Code != http.StatusOK || !bytes.Equal(cleared.Body.Bytes(), service.representation) ||
		service.input != (apiTypes.BackingBackupPolicyReplacementRequest{}) {
		t.Fatalf(
			"PUT clear status/representation/input = %d, %q, %#v",
			cleared.Code,
			cleared.Body.String(),
			service.input,
		)
	}
}

func TestBackingBackupPolicyRoutesRejectUnprotectedOrForeignInput(t *testing.T) {
	service := &backingBackupPolicyRouteFixture{}
	server := New(nil, nil, Options{BackingBackupPolicies: service})
	for _, test := range []struct {
		path   string
		key    string
		body   string
		status int
	}{
		{backingPolicyTestPath, "", `{"enabled":false}`, http.StatusUnprocessableEntity},
		{backingPolicyTestPath, backingPolicyTestKey, `{"enabled":false,"sources":[]}`, http.StatusBadRequest},
		{backingPolicyTestPath, backingPolicyTestKey, `{"enabled":false,"encryption":"none"}`, http.StatusUnprocessableEntity},
		{backingPolicyTestPath, backingPolicyTestKey, `{"enabled":false,"keep":0}`, http.StatusUnprocessableEntity},
		{
			"/api/v1/backing-services/env_01AAAAAAAAAAAAAAAAAAAAAAAA/backup-policy", backingPolicyTestKey,
			`{"enabled":false}`, http.StatusUnprocessableEntity,
		},
	} {
		response := httptest.NewRecorder()
		server.HTTPHandler().ServeHTTP(response, backingBackupPolicyTestRequest(test.path, test.key, test.body))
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
	if service.writeProject != "" {
		t.Fatalf("malformed request reached service for %q", service.writeProject)
	}
	service.readError = errs.New(errs.KindBackingServiceNotFound, "backing service was not found")
	missing := httptest.NewRecorder()
	server.HTTPHandler().ServeHTTP(missing, httptest.NewRequest(http.MethodGet, backingPolicyTestPath, nil))
	if missing.Code != http.StatusNotFound ||
		!strings.Contains(missing.Body.String(), string(errs.CodeBackingServiceNotFound)) {
		t.Fatalf("missing Backing Service returned %d, %s", missing.Code, missing.Body)
	}
}

func backingBackupPolicyTestRequest(path, key, body string) *http.Request {
	request := httptest.NewRequest(http.MethodPut, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	return request
}

type backingBackupPolicyRouteFixture struct {
	readProject    string
	readError      error
	writeProject   string
	key            string
	input          apiTypes.BackingBackupPolicyReplacementRequest
	representation []byte
}

func (service *backingBackupPolicyRouteFixture) GetBackingBackupPolicy(
	_ context.Context, projectID string,
) (apiTypes.BackingBackupPolicy, error) {
	service.readProject = projectID
	return apiTypes.BackingBackupPolicy{}, service.readError
}

func (service *backingBackupPolicyRouteFixture) SetBackingBackupPolicy(
	_ context.Context, projectID string, input apiTypes.BackingBackupPolicyReplacementRequest, key string,
) (apiTypes.BackingBackupPolicyMutationResult, error) {
	service.writeProject, service.input, service.key = projectID, input, key
	return apiTypes.BackingBackupPolicyMutationResult{Representation: service.representation}, nil
}
