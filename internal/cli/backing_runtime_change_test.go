package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/cli/apiclient"
	clicommon "github.com/AlanD20/groundplane/internal/cli/common"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

func TestBackingRuntimeChangeCommandsPreserveReviewedSettings(t *testing.T) {
	const key = "test-runtime-change-key"
	const after = "task_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	const accepted = "task_01ARZ3NDEKTSV4RRFFQ69G5FAX"
	const path = "/api/v1/backing-services/" + backupPolicyProjectID + "/runtime-changes"
	approval := strings.Repeat("a", 64)
	proposed := []string{"postgres", "-c", "application_name=test,runtime"}
	var paths []string
	reviews := 0
	handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		paths = append(paths, request.URL.Path)
		switch request.URL.Path {
		case "/api/v1/projects":
			if request.Method != http.MethodGet || request.URL.Query().Get("kind") != "backing" {
				t.Errorf("unexpected Backing Service lookup: %s %s", request.Method, request.URL)
			}
			writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(
				`{"items":[{"id":%q,"slug":"shared-postgres"}]}`, backupPolicyProjectID))
		case path + "/review":
			reviews++
			var input apiTypes.BackingPostgresRuntimeChangeReviewRequest
			decodeBackingRestoreTestRequest(t, request, &input)
			if request.Method != http.MethodPost || len(request.Header.Values("Idempotency-Key")) != 0 ||
				input.Image != nil {
				t.Error("review must send the read-only request and preserve omitted image")
			}
			if reviews == 1 && (input.Maintenance || input.CPUs != nil || input.Memory != nil ||
				input.Command == nil || !slices.Equal(*input.Command, proposed)) {
				t.Error("review lost ordered arguments or settings omission")
			}
			if reviews == 2 &&
				(!input.Maintenance || input.CPUs == nil || *input.CPUs != 0 || input.Memory == nil || *input.Memory != "" ||
					input.Command == nil || len(*input.Command) != 0) {
				t.Error("review lost explicit maintenance and empty settings")
			}
			writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(
				`{"review_id":%q,"approval_sha256":%q,"apply_available":true,"mode":"managed"}`,
				backingRestoreTestReviewID,
				approval,
			))
		case path:
			var input apiTypes.BackingPostgresRuntimeChangeApplyRequest
			decodeBackingRestoreTestRequest(t, request, &input)
			if request.Method != http.MethodPost ||
				!slices.Equal(request.Header.Values("Idempotency-Key"), []string{key}) ||
				input.ReviewID != backingRestoreTestReviewID ||
				input.ApprovalSHA256 != approval ||
				!input.Maintenance ||
				input.CPUs == nil ||
				*input.CPUs != 0 ||
				input.Memory == nil ||
				*input.Memory != "" ||
				input.Command == nil ||
				len(*input.Command) != 0 ||
				!slices.Equal(input.After, []string{after}) {
				t.Error("apply lost the reviewed approval, explicit settings or protected request")
			}
			writeBackupPolicyTestResponse(t, writer, http.StatusAccepted, fmt.Sprintf(`{"task_id":%q}`, accepted))
		default:
			t.Errorf("unexpected request %s", request.URL)
			writer.WriteHeader(http.StatusNotFound)
		}
	})
	output, err := executeBackingRuntimeChange(handler, Scope{}, "review", "shared-postgres", "--command",
		`["postgres","-c","application_name=test,runtime"]`)
	var review apiTypes.BackingPostgresRuntimeChangeReview
	if err != nil || json.Unmarshal([]byte(output), &review) != nil || review.ReviewID != backingRestoreTestReviewID ||
		review.ApprovalSHA256 != approval || !review.ApplyAvailable {
		t.Fatalf("runtime-change review = %s (%v)", output, err)
	}
	output, err = executeBackingRuntimeChange(handler, Scope{AsID: true}, "review", backupPolicyProjectID,
		"--maintenance", "--cpus=0", "--memory=", "--command=[]")
	if err != nil || json.Unmarshal([]byte(output), &review) != nil {
		t.Fatalf("runtime-change review = %s (%v)", output, err)
	}
	output, err = executeBackingRuntimeChange(
		handler,
		Scope{AsID: true},
		"apply",
		backupPolicyProjectID,
		"--maintenance",
		"--review-id",
		review.ReviewID,
		"--approval-sha256",
		review.ApprovalSHA256,
		"--idempotency-key",
		key,
		"--after",
		after,
		"--cpus=0",
		"--memory=",
		"--command=[]",
	)
	var task apiTypes.TaskAccepted
	if err != nil || json.Unmarshal([]byte(output), &task) != nil || task.TaskID != accepted {
		t.Fatalf("runtime-change apply = %s (%v)", output, err)
	}
	if !slices.Equal(paths, []string{"/api/v1/projects", path + "/review", path + "/review", path}) {
		t.Fatalf("unexpected lookup or request order: %v", paths)
	}
}

func TestBackingRuntimeChangeRejectsMalformedCommandBeforeLookup(t *testing.T) {
	handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		t.Errorf("invalid command reached %s", request.URL)
		writer.WriteHeader(http.StatusNotFound)
	})
	for _, invalid := range []string{"", "null", `["postgres",null]`, `["postgres",1]`, `"postgres"`, "postgres -v"} {
		_, err := executeBackingRuntimeChange(handler, Scope{}, "review", "shared-postgres", "--command="+invalid)
		if err == nil || !strings.Contains(err.Error(), "--command requires a JSON array of strings") {
			t.Fatalf("invalid command was not rejected by the CLI: %v", err)
		}
	}
}

func executeBackingRuntimeChange(handler http.HandlerFunc, scope Scope, args ...string) (string, error) {
	var output bytes.Buffer
	client := apiclient.New("http://test.invalid")
	client.HTTP.Transport = backingBackupTestTransport{handler: handler}
	app := &App{Client: client, Scope: scope, Out: clicommon.NewWriter(clicommon.FormatJSON, true, &output)}
	cmd := newBackingServiceCmd()
	cmd.SetContext(context.WithValue(context.Background(), appKey{}, app))
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	cmd.SetArgs(append([]string{"runtime-change"}, args...))
	err := cmd.Execute()
	return output.String(), err
}
