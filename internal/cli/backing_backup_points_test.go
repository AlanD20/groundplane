package cli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

// Whole-instance history must use the Backing Project even when resolving a
// slug, and the opaque cursor must survive transport unchanged.
func TestBackingBackupPointsListPreservesScopeAndCursor(t *testing.T) {
	t.Parallel()
	for _, variant := range []struct {
		name, target, cursor string
		asID                 bool
	}{
		{name: "slug", target: "shared-postgres", cursor: "opaque+/="},
		{name: "ID", target: backupPolicyProjectID, asID: true},
	} {
		t.Run(variant.name, func(t *testing.T) {
			requests := 0
			handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				requests++
				writer.Header().Set("Content-Type", "application/json")
				if request.Method != http.MethodGet || request.Header.Get("Idempotency-Key") != "" {
					t.Errorf(
						"unexpected request method or idempotency key: %s %s",
						request.Method,
						request.URL.String(),
					)
				}
				switch request.URL.Path {
				case "/api/v1/projects":
					if variant.asID || request.URL.Query().Get("kind") != "backing" {
						t.Errorf("unexpected project lookup: %s", request.URL.String())
					}
					writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(
						`{"items":[{"id":%q,"slug":"shared-postgres"}]}`, backupPolicyProjectID))
				case backingBackupTestPath + "/recovery-points":
					query := request.URL.Query()
					if query.Get("cursor") != variant.cursor || len(query) > 1 ||
						variant.cursor == "" && len(query) != 0 {
						t.Errorf("point list query = %q, want cursor %q", request.URL.RawQuery, variant.cursor)
					}
					writeBackupPolicyTestResponse(t, writer, http.StatusOK, `{
						"items":[{
							"id":"rp_01ARZ3NDEKTSV4RRFFQ69G5FAV","source_kind":"instance",
							"source_id":"spt_01ARZ3NDEKTSV4RRFFQ69G5FAV","target_id":"svc_01ARZ3NDEKTSV4RRFFQ69G5FAV",
							"created_at":"2026-04-04T10:00:00Z","size_bytes":1024,"encrypted":true,"key_era":2,
							"status":"verified","connector_id":"con_01ARZ3NDEKTSV4RRFFQ69G5FAV",
							"connector_endpoint":"https://objects.example.test","connector_bucket":"backing-archives","connector_prefix":"postgres",
							"capture":{"task_id":"task_01ARZ3NDEKTSV4RRFFQ69G5FAV","created_at":"2026-04-04T10:00:00Z","source_count":1},
							"database":{"family":"postgres","source_server_version":"16.8","backup_tool_version":"16.8","artifact_format":"postgres-base-backup-v1"}
						}],"next_cursor":"opaque-next"
					}`)
				default:
					t.Errorf("unexpected request: %s", request.URL.String())
					writer.WriteHeader(http.StatusNotFound)
				}
			})
			args := []string{"backup", "points", "list", variant.target}
			if variant.cursor != "" {
				args = append(args, "--cursor", variant.cursor)
			}
			output := executeBackingBackup(t, handler, Scope{AsID: variant.asID}, args...)
			var page apiTypes.BackingRecoveryPointPage
			if err := json.Unmarshal([]byte(output), &page); err != nil {
				t.Fatalf("decode CLI recovery point page: %v", err)
			}
			if page.NextCursor != "opaque-next" || len(page.Items) != 1 {
				t.Fatalf("unexpected page: %s", output)
			}
			point := page.Items[0]
			if point.SourceKind != "instance" || point.Database.ArtifactFormat != "postgres-base-backup-v1" ||
				point.Database.SourceServerVersion != "16.8" || point.KeyEra != 2 || point.Capture == nil || point.Capture.SourceCount != 1 {
				t.Fatalf("CLI lost instance evidence: %s", output)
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
