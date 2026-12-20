package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/cli/apiclient"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	backingRestoreTestPoint    = "rp_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	backingRestoreTestReviewID = "plan_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	backingRestoreTestPath     = backingBackupTestPath + "/restores"
)

// Review exposes the maintenance and consumer scope. Apply must confirm the
// exact resulting review, using the supplied key and prerequisite Tasks.
func TestBackingBackupRestoreReviewAndApply(t *testing.T) {
	t.Parallel()
	approval := strings.Repeat("a1", 32)
	const key = "backing-restore-review-0001"
	const firstTask = "task_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const secondTask = "task_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	const priorVolume = "vol_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	const affectedAttach = "att_01ARZ3NDEKTSV4RRFFQ69G5FAX"
	var requests []string
	handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests = append(requests, request.URL.Path)
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/api/v1/projects":
			if request.Method != http.MethodGet || request.URL.Query().Get("kind") != "backing" {
				t.Errorf("unexpected project lookup: %s %s", request.Method, request.URL.String())
			}
			writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(
				`{"items":[{"id":%q,"slug":"shared-postgres"}]}`, backupPolicyProjectID))
		case backingRestoreTestPath + "/review":
			if request.Method != http.MethodPost || len(request.Header.Values("Idempotency-Key")) != 0 {
				t.Errorf(
					"review request = %s with idempotency keys %q",
					request.Method,
					request.Header.Values("Idempotency-Key"),
				)
			}
			var input apiTypes.BackingInstanceRestoreReviewRequest
			decodeBackingRestoreTestRequest(t, request, &input)
			if input.RecoveryPointID != backingRestoreTestPoint {
				t.Errorf("review point = %q", input.RecoveryPointID)
			}
			writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(`{
				"review_id":%q,"approval_sha256":%q,"backing_project_id":%q,"backing_service_id":"svc_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				"recovery_point_id":%q,"recovery_format":"postgres-base-backup-v1","source_server_version":"16.8",
				"candidate_image":"postgres:16.8","candidate_volume_id":"vol_01ARZ3NDEKTSV4RRFFQ69G5FAX","prior_volume_id":%q,
				"primary_absent":false,"mode":"direct","maintenance":true,"affected_consumers":[{
					"attach_id":%q,"service_id":"svc_01ARZ3NDEKTSV4RRFFQ69G5FAY","environment_id":%q,"project_id":%q,"tenant_id":%q
				}]
			}`, backingRestoreTestReviewID, approval, backupPolicyProjectID, backingRestoreTestPoint, priorVolume,
				affectedAttach, backupPolicyTestEnvironmentID, backupPolicyProjectID, backupPolicyTenantID))
		case backingRestoreTestPath:
			keys := request.Header.Values("Idempotency-Key")
			if request.Method != http.MethodPost || len(keys) != 1 || keys[0] != key {
				t.Errorf("apply request = %s with idempotency keys %q", request.Method, keys)
			}
			var input apiTypes.BackingInstanceRestoreApplyRequest
			decodeBackingRestoreTestRequest(t, request, &input)
			if input.RecoveryPointID != backingRestoreTestPoint || input.ReviewID != backingRestoreTestReviewID ||
				input.ApprovalSHA256 != approval || !slices.Equal(input.After, []string{firstTask, secondTask}) {
				t.Errorf("apply did not confirm the exact review: %#v", input)
			}
			writeBackupPolicyTestResponse(t, writer, http.StatusAccepted, fmt.Sprintf(`{"task_id":%q}`, firstTask))
		default:
			t.Errorf("unexpected request: %s", request.URL.String())
			writer.WriteHeader(http.StatusNotFound)
		}
	})

	output := executeBackingBackup(
		t,
		handler,
		Scope{},
		"backup",
		"restore",
		"review",
		"shared-postgres",
		"--point",
		backingRestoreTestPoint,
	)
	var review apiTypes.BackingInstanceRestoreReview
	if err := json.Unmarshal([]byte(output), &review); err != nil || review.ReviewID != backingRestoreTestReviewID ||
		review.ApprovalSHA256 != approval || review.PriorVolumeID != priorVolume || !review.Maintenance ||
		len(review.AffectedConsumers) != 1 || review.AffectedConsumers[0].AttachID != affectedAttach {
		t.Fatalf("CLI lost Review evidence: %s (%v)", output, err)
	}
	output = executeBackingBackup(t, handler, Scope{AsID: true}, "backup", "restore", "apply", backupPolicyProjectID,
		"--point", review.RecoveryPointID, "--review-id", review.ReviewID, "--approval-sha256", review.ApprovalSHA256,
		"--idempotency-key", key, "--after", firstTask, "--after", secondTask)
	var task apiTypes.TaskAccepted
	if err := json.Unmarshal([]byte(output), &task); err != nil || task.TaskID != firstTask {
		t.Fatalf("CLI receipt = %s (%v)", output, err)
	}
	if want := []string{"/api/v1/projects", backingRestoreTestPath + "/review", backingRestoreTestPath}; !slices.Equal(
		requests,
		want,
	) {
		t.Fatalf("request paths = %v, want %v", requests, want)
	}
}

func TestBackingBackupRestoreApplyRejectsMalformedApprovalBeforeDispatch(t *testing.T) {
	t.Parallel()
	client := apiclient.New("http://test.invalid")
	client.HTTP.Transport = backingBackupTestTransport{
		handler: func(writer http.ResponseWriter, request *http.Request) {
			t.Errorf("malformed approval reached the API: %s", request.URL.String())
			writer.WriteHeader(http.StatusInternalServerError)
		},
	}
	cmd := newBackingServiceCmd()
	cmd.SetContext(context.WithValue(context.Background(), appKey{}, &App{Client: client}))
	cmd.SetArgs([]string{"backup", "restore", "apply", "shared-postgres", "--point", backingRestoreTestPoint,
		"--review-id", backingRestoreTestReviewID, "--approval-sha256", strings.Repeat("A", 64)})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	if kind, _ := errs.KindOf(cmd.Execute()); kind != errs.KindValidationFailed {
		t.Fatalf("malformed approval returned kind %v", kind)
	}
}

func decodeBackingRestoreTestRequest(t *testing.T, request *http.Request, input any) {
	t.Helper()
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(input); err != nil {
		t.Errorf("invalid request body: %v", err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		t.Errorf("request must contain one JSON document, got %v", err)
	}
}
