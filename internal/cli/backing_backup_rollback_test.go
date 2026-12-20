package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/cli/apiclient"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

const (
	backingRollbackTestTaskID = "task_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	backingRollbackTestPath   = backingRestoreTestPath + "/" + backingRollbackTestTaskID + "/rollback"
)

// Review and protected Apply both carry the explicit data-loss choice. In
// particular, the optional Review field must survive wire encoding as false.
func TestBackingBackupRollbackReviewAndApply(t *testing.T) {
	t.Parallel()
	for _, discard := range []bool{false, true} {
		t.Run(strconv.FormatBool(discard), func(t *testing.T) {
			const key = "backing-rollback-review-0001"
			const acceptedTask = "task_01ARZ3NDEKTSV4RRFFQ69G5FAW"
			const earlierTask = "task_01ARZ3NDEKTSV4RRFFQ69G5FAX"
			const originalVolume = "vol_01ARZ3NDEKTSV4RRFFQ69G5FAV"
			const candidateVolume = "vol_01ARZ3NDEKTSV4RRFFQ69G5FAW"
			approval := strings.Repeat("d1", 32)
			var paths []string
			handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				paths = append(paths, request.URL.Path)
				writer.Header().Set("Content-Type", "application/json")
				switch request.URL.Path {
				case "/api/v1/projects":
					if request.Method != http.MethodGet || request.URL.Query().Get("kind") != "backing" {
						t.Errorf("unexpected Backing Service lookup: %s %s", request.Method, request.URL.String())
					}
					writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(
						`{"items":[{"id":%q,"slug":"shared-postgres"}]}`, backupPolicyProjectID))
				case backingRollbackTestPath + "/review":
					if request.Method != http.MethodPost || len(request.Header.Values("Idempotency-Key")) != 0 {
						t.Errorf(
							"review request = %s with idempotency keys %q",
							request.Method,
							request.Header.Values("Idempotency-Key"),
						)
					}
					var input struct {
						DiscardCandidateWrites *bool `json:"discard_candidate_writes"`
					}
					decodeBackingRestoreTestRequest(t, request, &input)
					if input.DiscardCandidateWrites == nil || *input.DiscardCandidateWrites != discard {
						t.Errorf("review did not send explicit consent %t: %#v", discard, input)
					}
					writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(`{
						"backing_project_id":%q,"restore_task_id":%q,"review_id":%q,"approval_sha256":%q,
						"candidate_may_have_written":%t,"discard_candidate_writes":%t,"original_volume_id":%q,
						"candidate_volume_id":%q,"original_blueprint_id":"bpr_example"
					}`, backupPolicyProjectID, backingRollbackTestTaskID, backingRestoreTestReviewID, approval,
						discard, discard, originalVolume, candidateVolume))
				case backingRollbackTestPath:
					keys := request.Header.Values("Idempotency-Key")
					if request.Method != http.MethodPost || len(keys) != 1 || keys[0] != key {
						t.Errorf("apply request = %s with idempotency keys %q", request.Method, keys)
					}
					var input struct {
						ReviewID               string   `json:"review_id"`
						ApprovalSHA256         string   `json:"approval_sha256"`
						DiscardCandidateWrites *bool    `json:"discard_candidate_writes"`
						After                  []string `json:"after"`
					}
					decodeBackingRestoreTestRequest(t, request, &input)
					if input.ReviewID != backingRestoreTestReviewID || input.ApprovalSHA256 != approval ||
						input.DiscardCandidateWrites == nil || *input.DiscardCandidateWrites != discard || !slices.Equal(input.After, []string{earlierTask}) {
						t.Errorf("apply lost exact rollback approval or prerequisites: %#v", input)
					}
					writeBackupPolicyTestResponse(
						t,
						writer,
						http.StatusAccepted,
						fmt.Sprintf(`{"task_id":%q}`, acceptedTask),
					)
				default:
					t.Errorf("unexpected request: %s", request.URL.String())
					writer.WriteHeader(http.StatusNotFound)
				}
			})
			choice := "--discard-candidate-writes=" + strconv.FormatBool(discard)
			output := executeBackingBackup(
				t,
				handler,
				Scope{},
				"backup",
				"restore",
				"rollback",
				"review",
				"shared-postgres",
				"--restore-task",
				backingRollbackTestTaskID,
				choice,
			)
			var review apiTypes.BackingPostgresRollbackReview
			if err := json.Unmarshal([]byte(output), &review); err != nil ||
				review.ReviewID != backingRestoreTestReviewID ||
				review.ApprovalSHA256 != approval ||
				review.DiscardCandidateWrites != discard ||
				review.CandidateMayHaveWritten != discard ||
				review.OriginalVolumeID != originalVolume ||
				review.CandidateVolumeID != candidateVolume {
				t.Fatalf("CLI lost Review evidence: %s (%v)", output, err)
			}
			output = executeBackingBackup(
				t,
				handler,
				Scope{AsID: true},
				"backup",
				"restore",
				"rollback",
				"apply",
				backupPolicyProjectID,
				"--restore-task",
				review.RestoreTaskID,
				choice,
				"--review-id",
				review.ReviewID,
				"--approval-sha256",
				review.ApprovalSHA256,
				"--idempotency-key",
				key,
				"--after",
				earlierTask,
			)
			var task apiTypes.TaskAccepted
			if err := json.Unmarshal([]byte(output), &task); err != nil || task.TaskID != acceptedTask {
				t.Fatalf("CLI receipt = %s (%v)", output, err)
			}
			if want := []string{"/api/v1/projects", backingRollbackTestPath + "/review", backingRollbackTestPath}; !slices.Equal(
				paths,
				want,
			) {
				t.Fatalf("request paths = %v, want %v", paths, want)
			}
		})
	}
}

func TestBackingBackupRollbackRequiresAnExplicitWriteChoice(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"review", "apply"} {
		for _, flag := range [][]string{nil, {"--discard-candidate-writes"}} {
			client := apiclient.New("http://test.invalid")
			client.HTTP.Transport = backingBackupTestTransport{
				handler: func(writer http.ResponseWriter, request *http.Request) {
					t.Errorf("implicit consent reached the API: %s", request.URL.String())
					writer.WriteHeader(http.StatusInternalServerError)
				},
			}
			cmd := newBackingServiceCmd()
			cmd.SetContext(context.WithValue(context.Background(), appKey{}, &App{Client: client}))
			args := []string{
				"backup",
				"restore",
				"rollback",
				action,
				"shared-postgres",
				"--restore-task",
				backingRollbackTestTaskID,
			}
			if action == "apply" {
				args = append(
					args,
					"--review-id",
					backingRestoreTestReviewID,
					"--approval-sha256",
					strings.Repeat("d1", 32),
				)
			}
			cmd.SetArgs(append(args, flag...))
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			if err := cmd.Execute(); err == nil || !strings.Contains(err.Error(), "discard-candidate-writes") {
				t.Fatalf("%s accepted implicit consent %v or returned an unrelated error: %v", action, flag, err)
			}
		}
	}
}
