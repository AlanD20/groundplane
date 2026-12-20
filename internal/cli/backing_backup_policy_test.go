package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/cli/apiclient"
	clicommon "github.com/AlanD20/groundplane/internal/cli/common"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

const backingBackupTestPath = "/api/v1/backing-services/" + backupPolicyProjectID

// Whole-instance selection must remain implicit while a named Connector is
// resolved in the Backing Service's own Environment.
func TestBackingBackupPolicySetUsesBackingConnectorScope(t *testing.T) {
	t.Parallel()
	key := "instance-policy-example-1"
	handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/api/v1/projects":
			if request.URL.Query().Get("kind") != "backing" {
				t.Errorf("project lookup did not filter Backing Services: %s", request.URL.String())
			}
			writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(
				`{"items":[{"id":%q,"slug":"shared-postgres"}]}`, backupPolicyProjectID))
		case backingBackupTestPath:
			writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(
				`{"project_id":%q,"environment_id":%q}`, backupPolicyProjectID, backupPolicyTestEnvironmentID))
		case "/api/v1/connectors":
			assertBackupPolicyEnvironmentQuery(t, request)
			writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(
				`{"items":[{"id":%q,"environment_id":%q,"name":"archive"}]}`,
				backupPolicyConnectorID, backupPolicyTestEnvironmentID))
		case backingBackupTestPath + "/backup-policy":
			assertBackingBackupPolicyRequest(t, request, key, apiTypes.BackingBackupPolicyReplacementRequest{
				Enabled: true, Frequency: "30 4 * * TUE", Keep: 7,
				Encryption: apiTypes.BackupEncryptionAge, ConnectorID: backupPolicyConnectorID,
			})
			writeBackupPolicyTestResponse(t, writer, http.StatusOK,
				`{"enabled":true,"source_id":"spt_01ARZ3NDEKTSV4RRFFQ69G5FAV","next_run_at":null}`)
		default:
			t.Errorf("unexpected request %s %s", request.Method, request.URL.String())
			writer.WriteHeader(http.StatusNotFound)
		}
	})
	output := executeBackingBackup(t, handler, Scope{}, "backup", "policy", "set", "shared-postgres",
		"--connector", "archive", "--frequency", "30 4 * * TUE", "--keep", "7", "--idempotency-key", key)
	if !strings.Contains(output, `"source_id": "spt_01ARZ3NDEKTSV4RRFFQ69G5FAV"`) {
		t.Fatalf("output did not identify instance source: %s", output)
	}
}

// Disabling execution preserves the configured destination and retention.
// Clearing submits a different replacement and needs no preliminary policy read.
func TestBackingBackupPolicyOffAndClearSubmitDistinctReplacements(t *testing.T) {
	t.Parallel()
	const key = "instance-policy-example-2"
	for _, variant := range []struct {
		flag     string
		preserve bool
		want     apiTypes.BackingBackupPolicyReplacementRequest
	}{
		{flag: "--off", preserve: true, want: apiTypes.BackingBackupPolicyReplacementRequest{
			Frequency: "0 2 * * *", Keep: 3, Encryption: apiTypes.BackupEncryptionAge, ConnectorID: backupPolicyConnectorID,
		}},
		{flag: "--clear"},
	} {
		t.Run(variant.flag, func(t *testing.T) {
			readPolicy := false
			handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if request.URL.Path != backingBackupTestPath+"/backup-policy" {
					t.Errorf("unexpected policy path: %s", request.URL.Path)
					writer.WriteHeader(http.StatusNotFound)
					return
				}
				if request.Method == http.MethodGet {
					readPolicy = true
					writeBackupPolicyTestResponse(t, writer, http.StatusOK, fmt.Sprintf(
						`{"enabled":true,"frequency":"0 2 * * *","keep":3,"encryption":"age","connector_id":%q,"next_run_at":null}`,
						backupPolicyConnectorID,
					))
					return
				}
				if readPolicy != variant.preserve {
					t.Errorf("policy read before replacement = %t, want %t", readPolicy, variant.preserve)
				}
				assertBackingBackupPolicyRequest(t, request, key, variant.want)
				writeBackupPolicyTestResponse(t, writer, http.StatusOK, `{"enabled":false,"next_run_at":null}`)
			})
			executeBackingBackup(t, handler, Scope{AsID: true},
				"backup", "policy", "set", backupPolicyProjectID, variant.flag, "--idempotency-key", key)
		})
	}
}

func executeBackingBackup(t *testing.T, handler http.HandlerFunc, scope Scope, args ...string) string {
	t.Helper()
	var output bytes.Buffer
	client := apiclient.New("http://test.invalid")
	client.HTTP.Transport = backingBackupTestTransport{handler: handler}
	app := &App{Client: client, Scope: scope, Out: clicommon.NewWriter(clicommon.FormatJSON, true, &output)}
	cmd := newBackingServiceCmd()
	cmd.SetContext(context.WithValue(context.Background(), appKey{}, app))
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	cmd.SetArgs(args)
	if err := cmd.Execute(); err != nil {
		t.Fatalf("execute command: %v", err)
	}
	return output.String()
}

type backingBackupTestTransport struct {
	handler http.HandlerFunc
}

func (transport backingBackupTestTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	recorder := httptest.NewRecorder()
	transport.handler(recorder, request)
	return recorder.Result(), nil
}

func assertBackingBackupPolicyRequest(
	t *testing.T,
	request *http.Request,
	key string,
	want apiTypes.BackingBackupPolicyReplacementRequest,
) {
	t.Helper()
	keys := request.Header.Values("Idempotency-Key")
	if request.Method != http.MethodPut || len(keys) != 1 || keys[0] != key {
		t.Errorf("request = %s with idempotency keys %q, want PUT with %q", request.Method, keys, key)
	}
	raw, err := io.ReadAll(request.Body)
	if err != nil {
		t.Error(err)
		return
	}
	var got apiTypes.BackingBackupPolicyReplacementRequest
	if err := json.Unmarshal(raw, &got); err != nil || got != want {
		t.Errorf("request body = %s (%v), want %#v", raw, err, want)
	}
}
