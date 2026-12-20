package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	testbackupruntime "github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	testkeyvalue "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

const (
	backingPointsTestProjectID = "prj_01AAAAAAAAAAAAAAAAAAAAAAAA"
	backingPointsTestPath      = "/api/v1/backing-services/" + backingPointsTestProjectID + "/recovery-points"
)

func TestBackingRecoveryPointRouteExposesVerifiedInstanceHistory(t *testing.T) {
	for _, engine := range []struct {
		format testbackupruntime.BackupRuntimeFormat
		family string
		server string
		tool   string
	}{
		{testbackupruntime.BackupRuntimeFormatPostgresInstance, "postgres", "16.9", "16.10"},
		{testbackupruntime.BackupRuntimeFormatMySQLInstance, "mysql", "8.4.10", "8.4.11"},
	} {
		t.Run(engine.family, func(t *testing.T) {
			point := backingRecoveryPointRouteRecord(engine.format, engine.server, engine.tool)
			reader := &backingRecoveryPointRouteFixture{
				page: testkeyvalue.Page[testbackupruntime.BackupRecoveryPointRecord]{
					Items: []testkeyvalue.Versioned[testbackupruntime.BackupRecoveryPointRecord]{
						{Record: point, Revision: 9, ReadRevision: 11},
					},
					NextCursor: "opaque-next", Revision: 11,
				},
			}
			server := New(nil, nil, Options{BackingRecoveryPoints: reader})
			response := httptest.NewRecorder()
			server.HTTPHandler().
				ServeHTTP(response, httptest.NewRequest(http.MethodGet, backingPointsTestPath+"?cursor=opaque%2Bcurrent", nil))
			if response.Code != http.StatusOK {
				t.Fatalf("GET status = %d, body = %s", response.Code, response.Body)
			}
			if reader.project != backingPointsTestProjectID || reader.cursor != "opaque+current" {
				t.Fatalf("reader received project %q and cursor %q", reader.project, reader.cursor)
			}
			var page apiTypes.BackingRecoveryPointPage
			if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil || len(page.Items) != 1 ||
				page.NextCursor != "opaque-next" {
				t.Fatalf("public page = %#v, %v", page, err)
			}
			item := page.Items[0]
			if item.SourceKind != "instance" || item.ID != point.ID || item.SourceID != point.SourceID ||
				item.TargetID != point.TargetID ||
				item.CreatedAt != "2026-08-27T12:00:00Z" ||
				item.SizeBytes != 128 ||
				!item.Encrypted ||
				item.KeyEra != 3 ||
				item.Status != apiTypes.RecoveryPointVerified ||
				item.ConnectorID != point.ConnectorID ||
				item.ConnectorEndpoint != point.ConnectorEndpoint ||
				item.ConnectorBucket != point.ConnectorBucket ||
				item.ConnectorPrefix != point.ConnectorPrefix ||
				item.Capture == nil ||
				item.Capture.TaskID != point.Capture.TaskID ||
				item.Capture.SourceCount != 1 ||
				item.Database != (apiTypes.RecoveryPointDatabase{Family: engine.family, ArtifactFormat: string(engine.format), SourceServerVersion: engine.server, BackupToolVersion: engine.tool}) {
				t.Fatalf("public recovery point = %#v", item)
			}
			for _, private := range []string{"private-object-key", "private-recipient", "private-catalog-digest", "private-tree-digest", `"revision"`, `"$schema"`, "environment_id", "verified_at"} {
				if strings.Contains(response.Body.String(), private) {
					t.Errorf("public response exposes %q: %s", private, response.Body)
				}
			}
		})
	}
}

func TestBackingRecoveryPointRouteRejectsConsumerHistory(t *testing.T) {
	point := backingRecoveryPointRouteRecord(testbackupruntime.BackupRuntimeFormatMySQL, "8.4.10", "8.4.11")
	point.SourceKind = testbackupruntime.BackupRuntimeSourceAttach
	reader := &backingRecoveryPointRouteFixture{page: testkeyvalue.Page[testbackupruntime.BackupRecoveryPointRecord]{
		Items: []testkeyvalue.Versioned[testbackupruntime.BackupRecoveryPointRecord]{{Record: point}},
	}}
	server := New(nil, nil, Options{BackingRecoveryPoints: reader})
	response := httptest.NewRecorder()
	server.HTTPHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, backingPointsTestPath, nil))
	if response.Code != http.StatusInternalServerError || strings.Contains(response.Body.String(), point.ID) {
		t.Fatalf("consumer history status/body = %d, %s", response.Code, response.Body)
	}
}

func backingRecoveryPointRouteRecord(
	format testbackupruntime.BackupRuntimeFormat,
	server, tool string,
) testbackupruntime.BackupRecoveryPointRecord {
	createdAt := time.Date(2026, time.August, 27, 12, 0, 0, 123000000, time.UTC)
	return testbackupruntime.BackupRecoveryPointRecord{
		BackupRecoveryPointSnapshot: testbackupruntime.BackupRecoveryPointSnapshot{
			BackupRecoveryPointTargetSnapshot: testbackupruntime.BackupRecoveryPointTargetSnapshot{
				ID: "rp_01J00000000000000000000000", EnvironmentID: "env_01AAAAAAAAAAAAAAAAAAAAAAAA",
				SourceID: "spt_01BBBBBBBBBBBBBBBBBBBBBBBB", SourceKind: testbackupruntime.BackupRuntimeSourceInstance,
				TargetID: "svc_01CCCCCCCCCCCCCCCCCCCCCCCC", ConnectorID: "con_01DDDDDDDDDDDDDDDDDDDDDDDD",
				ConnectorEndpoint: "https://objects.example.test", ConnectorBucket: "backup", ConnectorPrefix: "instances",
				ObjectKey: "private-object-key", SourceFormat: format, Encryption: testbackupruntime.BackupRuntimeEncryptionAge,
				KeyEra: 3, Recipient: "private-recipient", CreatedAt: createdAt,
			},
			Evidence: testbackupruntime.BackupArtifactEvidence{StoredSizeBytes: 128},
			InstanceArchive: testbackupruntime.BackupInstanceArchiveEvidence{
				SourceServerVersion: server, BackupToolVersion: tool,
				CatalogInventorySHA256: "private-catalog-digest", FullTreeSHA256: "private-tree-digest",
			},
		},
		VerifiedAt: createdAt.Add(time.Second),
		Capture: testbackupruntime.BackupRecoveryPointCapture{
			TaskID: "task_01EEEEEEEEEEEEEEEEEEEEEEEE", SourceCount: 1, CreatedAt: createdAt,
		},
	}
}

type backingRecoveryPointRouteFixture struct {
	project string
	cursor  string
	page    testkeyvalue.Page[testbackupruntime.BackupRecoveryPointRecord]
}

func (reader *backingRecoveryPointRouteFixture) ListBackingRecoveryPoints(
	_ context.Context, project, cursor string,
) (testkeyvalue.Page[testbackupruntime.BackupRecoveryPointRecord], error) {
	reader.project, reader.cursor = project, cursor
	return reader.page, nil
}
