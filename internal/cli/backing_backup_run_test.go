package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/oklog/ulid/v2"
)

// Whole-instance dispatch must keep the policy's source implicit even when
// the operator supplies prerequisite Tasks.
func TestBackingBackupRunSubmitsOnlyPrerequisites(t *testing.T) {
	t.Parallel()
	const firstTask = "task_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const secondTask = "task_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	for _, variant := range []struct {
		name, target string
		asID         bool
		after        []string
	}{
		{name: "slug with after", target: "shared-postgres", after: []string{firstTask, secondTask}},
		{name: "ID without after", target: backupPolicyProjectID, asID: true},
	} {
		t.Run(variant.name, func(t *testing.T) {
			requests := 0
			handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				requests++
				writer.Header().Set("Content-Type", "application/json")
				switch request.URL.Path {
				case "/api/v1/projects":
					if variant.asID || request.Method != http.MethodGet ||
						request.URL.Query().Get("kind") != "backing" {
						t.Errorf("unexpected project lookup: %s %s", request.Method, request.URL.String())
					}
					writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(
						`{"items":[{"id":%q,"slug":"shared-postgres"}]}`, backupPolicyProjectID))
				case backingBackupTestPath + "/backups":
					if request.Method != http.MethodPost || len(request.URL.Query()) != 0 {
						t.Errorf("unexpected dispatch: %s %s", request.Method, request.URL.String())
					}
					keys := request.Header.Values("Idempotency-Key")
					if len(keys) != 1 {
						t.Errorf("dispatch idempotency keys = %v, want exactly one", keys)
					} else if _, err := ulid.ParseStrict(keys[0]); err != nil {
						t.Errorf("dispatch idempotency key = %q, want raw ULID", keys[0])
					}
					decoder := json.NewDecoder(request.Body)
					decoder.DisallowUnknownFields()
					var input apiTypes.TaskRunAfterRequest
					if err := decoder.Decode(&input); err != nil || !slices.Equal(input.After, variant.after) {
						t.Errorf("dispatch prerequisites = %v (%v), want %v", input.After, err, variant.after)
					}
					if err := decoder.Decode(&struct{}{}); err != io.EOF {
						t.Errorf("dispatch must contain one JSON document, got %v", err)
					}
					writeBackupPolicyTestResponse(
						t,
						writer,
						http.StatusAccepted,
						fmt.Sprintf(`{"task_id":%q}`, firstTask),
					)
				default:
					t.Errorf("unexpected request: %s", request.URL.String())
					writer.WriteHeader(http.StatusNotFound)
				}
			})
			args := []string{"backup", "run", variant.target}
			for _, id := range variant.after {
				args = append(args, "--after", id)
			}
			output := executeBackingBackup(t, handler, Scope{AsID: variant.asID}, args...)
			var task apiTypes.TaskAccepted
			if err := json.Unmarshal([]byte(output), &task); err != nil || task.TaskID != firstTask {
				t.Fatalf("CLI receipt = %s (%v)", output, err)
			}
			wantRequests := 2
			if variant.asID {
				wantRequests = 1
			}
			if requests != wantRequests {
				t.Fatalf("request count = %d, want %d", requests, wantRequests)
			}
		})
	}
}
