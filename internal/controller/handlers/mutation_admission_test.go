package handlers

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const nativeAdmissionTaskID = "task_01ARZ3NDEKTSV4RRFFQ69G5FAV"

type lowStorageAdmission struct{}

func (lowStorageAdmission) CheckNewMutation(context.Context) error {
	return errs.New(errs.KindStorageUnavailable, "storage reserve is low")
}

// Rationale: storage pressure must stop synchronous edits as well as Task
// submissions, without removing the read and existing-Task recovery paths.
func TestStorageAdmissionHTTPRecoveryBoundaries(t *testing.T) {
	for _, test := range []struct {
		method, path string
		allowed      bool
	}{
		{"PATCH", "/api/v1/scripts/scr_x", false},
		{"POST", "/api/v1/controller/update", false},
		{"GET", "/api/v1/tasks", true},
		{"POST", "/api/v1/environments/env_x/blueprint/validate", true},
		{"POST", "/api/v1/environments/env_01ARZ3NDEKTSV4RRFFQ69G5FAV/restore/preview", true},
		{"POST", "/api/v1/environments/env_x/restore/preview", false},
		{"POST", "/api/v1/tasks/" + nativeAdmissionTaskID + "/retry", true},
		{"POST", "/api/v1/tasks/" + nativeAdmissionTaskID + "/abort", true},
		{"POST", "/api/v1/tasks/" + nativeAdmissionTaskID + "/abort/extra", false},
	} {
		t.Run(test.method+test.path, func(t *testing.T) {
			server, calls := idempotencyBoundaryServer()
			server.storageAdmission = lowStorageAdmission{}
			request := httptest.NewRequest(test.method, test.path, nil)
			request.Header.Set(idempotencyKeyHeader, "storage-boundary-0001")
			response := httptest.NewRecorder()
			server.HTTPHandler().ServeHTTP(response, request)
			want, wantCalls := http.StatusServiceUnavailable, 0
			if test.allowed {
				want, wantCalls = http.StatusNoContent, 1
			}
			if response.Code != want || *calls != wantCalls {
				t.Fatalf("status=%d mutations=%d; want %d/%d", response.Code, *calls, want, wantCalls)
			}
		})
	}
}

type closedMutationAdmission struct {
	calls   int
	failure error
	open    bool
}

func (admission *closedMutationAdmission) CheckMutation(_ context.Context, nativeAbortTaskID string) error {
	admission.calls++
	if admission.failure != nil {
		return admission.failure
	}
	if admission.open || nativeAbortTaskID == nativeAdmissionTaskID {
		return nil
	}
	return errs.New(errs.KindResourceInUse, "native recovery is active")
}

// Rationale: listeners are a qualification prerequisite, not write permission.
// A real Script authoring route must not reach its mutation port during trial.
// QA: UP-10, SCRIPT-01; real route with fake admission/mutation ports.
func TestNativeMutationAdmissionBlocksScriptAuthoring(t *testing.T) {
	mutations, admission := &scriptOrderRouteMutations{}, &closedMutationAdmission{}
	server := New(nil, slog.New(slog.NewTextHandler(io.Discard, nil)), Options{
		ScriptMutations: mutations, MutationAdmission: admission,
	})
	request := func() *httptest.ResponseRecorder {
		request := httptest.NewRequest(
			http.MethodPatch,
			"/api/v1/scripts/scr_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			strings.NewReader(`{"order":42}`),
		)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set(idempotencyKeyHeader, "trial-script-edit-0001")
		response := httptest.NewRecorder()
		server.HTTPHandler().ServeHTTP(response, request)
		return response
	}
	for index, failure := range []error{nil, errs.New(errs.KindInternal, "journal unavailable"), errors.New("private-journal-path")} {
		admission.failure = failure
		response := request()
		want := http.StatusConflict
		if failure != nil {
			want = http.StatusInternalServerError
		}
		if response.Code != want || mutations.calls != 0 || admission.calls != index+1 ||
			strings.Contains(response.Body.String(), "private-journal-path") {
			t.Fatalf(
				"trial admitted metadata or leaked a failure: status=%d writes=%d checks=%d",
				response.Code,
				mutations.calls,
				admission.calls,
			)
		}
	}
	admission.failure, admission.open = nil, true
	if response := request(); response.Code != http.StatusOK || mutations.calls != 1 {
		t.Fatal("qualified authoring did not resume")
	}
}

// Rationale: read access, native acceptance replay and the exact native Task's
// Abort/operation-classified Retry remain usable. Other Tasks and adjacent paths
// cannot borrow those exceptions. This guard grants no operation Retry authority.
// QA: UP-10; HTTP admission only, not replay, Retry classification or execution.
func TestNativeMutationAdmissionHTTPExceptionsAreExact(t *testing.T) {
	for _, test := range []struct {
		method, path string
		allowed      bool
	}{
		{"GET", "/api/v1/scripts", true},
		{"HEAD", "/api/v1/tasks/" + nativeAdmissionTaskID, true},
		{"POST", "/api/v1/environments/env_x/blueprint/validate", true},
		{"POST", "/api/v1/environments/env_x/export-key", true},
		{"POST", "/api/v1/controller/update", true},
		{"POST", "/api/v1/tasks/" + nativeAdmissionTaskID + "/abort", true},
		{"POST", "/api/v1/tasks/task_01ARZ3NDEKTSV4RRFFQ69G5FAW/abort", false},
		{"POST", "/api/v1/tasks/" + nativeAdmissionTaskID + "/retry", true},
		{"POST", "/api/v1/tasks/task_01ARZ3NDEKTSV4RRFFQ69G5FAW/retry", false},
		{"POST", "/api/v1/tasks/" + nativeAdmissionTaskID + "/retry/extra", false},
		{"DELETE", "/api/v1/tasks/" + nativeAdmissionTaskID + "/abort", false},
		{"POST", "/api/v1/tasks/" + nativeAdmissionTaskID + "/abort/extra", false},
		{"PATCH", "/api/v1/controller/update", false},
		{"POST", "/api/v1/controller/update/extra", false},
		{"PUT", "/api/v1/environments/env_x/blueprint", false},
		{"POST", "/api/v1/environments/env_x/blueprint/validate/extra", false},
	} {
		t.Run(test.method+test.path, func(t *testing.T) {
			server, calls := idempotencyBoundaryServer()
			server.mutationAdmission = &closedMutationAdmission{}
			request := httptest.NewRequest(test.method, test.path, nil)
			request.Header.Set(idempotencyKeyHeader, "trial-boundary-0001")
			response := httptest.NewRecorder()
			server.HTTPHandler().ServeHTTP(response, request)
			want := http.StatusConflict
			wantCalls := 0
			if test.allowed {
				want = http.StatusNoContent
				wantCalls = 1
			}
			if response.Code != want || *calls != wantCalls {
				t.Fatalf("exception status=%d writes=%d, allowed=%v", response.Code, *calls, test.allowed)
			}
		})
	}
}
