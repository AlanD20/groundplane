package cli

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/cli/apiclient"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// QA: BACK-05, UI-03; local CLI admission only, not API/Console validation or durable publication.
// Rationale: omitted and empty authentication flags must fail locally without
// publishing a request or relying on a server to choose a mode.
func TestBackingServiceCreateRequiresValkeyAuthentication(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		t.Error("missing Valkey authentication reached the API")
		writer.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	for _, extra := range [][]string{nil, {"--authentication", ""}} {
		command := newBackingServiceCmd()
		command.SetContext(context.WithValue(context.Background(), appKey{}, &App{Client: apiclient.New(server.URL)}))
		command.SetOut(io.Discard)
		command.SetErr(io.Discard)
		command.SetArgs(
			append([]string{"create", "cache", "--adapter", "valkey", "--adapter-version", "9", "--name", "Cache",
				"--network-pool", "10.80.0.0/24", "--zone-name", "data", "--zone-subnet", "10.80.0.0/24"}, extra...),
		)
		err := command.Execute()
		if kind, _ := errs.KindOf(err); kind != errs.KindValidationFailed {
			t.Fatalf("missing authentication error = %v", err)
		}
	}
}

// QA: BACK-05, UI-01; local CLI-to-HTTP request and response shaping only, not Valkey provisioning.
// Rationale: an explicitly selected password mode is sent unchanged.
func TestBackingServiceCreateSendsValkeyAuthentication(t *testing.T) {
	t.Parallel()

	server := exactRequestServer(
		t,
		http.MethodPost,
		"/api/v1/backing-services",
		`{"adapter":"valkey","adapter_version":"9","authentication":"password","name":"Shared Valkey","network_pool":"10.20.0.0/16","slug":"shared-valkey","zone":{"internal":true,"name":"data","subnet":"10.20.1.0/24"}}`,
		http.StatusAccepted,
		`{"task_id":"task_01ARZ3NDEKTSV4RRFFQ69G5FAV"}`,
	)
	defer server.Close()

	output := executeNoun(
		t,
		newBackingServiceCmd(),
		server.URL,
		Scope{},
		"create", "shared-valkey",
		"--name", "Shared Valkey",
		"--adapter", "valkey",
		"--adapter-version", "9",
		"--authentication", "password",
		"--network-pool", "10.20.0.0/16",
		"--zone-name", "data",
		"--zone-subnet", "10.20.1.0/24",
		"--zone-internal",
	)
	if want := "\"task_id\": \"task_01ARZ3NDEKTSV4RRFFQ69G5FAV\""; !strings.Contains(output, want) {
		t.Fatalf("output = %q, want %q", output, want)
	}
}

func TestBackingServiceCreateSendsPostgresConnectionMode(t *testing.T) {
	t.Parallel()

	server := exactRequestServer(
		t,
		http.MethodPost,
		"/api/v1/backing-services",
		`{"adapter":"postgres","adapter_version":"16","connection_mode":"managed","name":"Shared PostgreSQL","network_pool":"10.20.0.0/16","slug":"shared-postgres","zone":{"internal":true,"name":"data","subnet":"10.20.1.0/24"}}`,
		http.StatusAccepted,
		`{"task_id":"task_01ARZ3NDEKTSV4RRFFQ69G5FAV"}`,
	)
	defer server.Close()

	executeNoun(t, newBackingServiceCmd(), server.URL, Scope{}, "create", "shared-postgres",
		"--name", "Shared PostgreSQL", "--adapter", "postgres", "--adapter-version", "16",
		"--connection-mode", "managed", "--network-pool", "10.20.0.0/16",
		"--zone-name", "data", "--zone-subnet", "10.20.1.0/24", "--zone-internal")
}

// QA: BACK-05, UI-01; local CLI rendering only, not cross-surface parity or stored instance policy.
// Rationale: Backing-service reads must expose the explicit immutable Valkey mode
// instead of omitting it or inferring it from an adapter or Attach.
func TestBackingServiceShowIncludesAuthentication(t *testing.T) {
	t.Parallel()

	server := exactRequestServer(
		t,
		http.MethodGet,
		"/api/v1/backing-services/prj_1",
		"",
		http.StatusOK,
		`{"authentication":"none","backing_network_id":"net_1","environment_id":"env_1","project_id":"prj_1","service_id":"svc_1"}`,
	)
	defer server.Close()

	output := executeNoun(t, newBackingServiceCmd(), server.URL, Scope{AsID: true}, "show", "prj_1")
	if want := "\"authentication\": \"none\""; !strings.Contains(output, want) {
		t.Fatalf("output = %q, want %q", output, want)
	}
}
