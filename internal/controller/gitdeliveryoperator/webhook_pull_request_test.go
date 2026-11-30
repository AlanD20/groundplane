package gitdeliveryoperator

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
)

func TestPullRequestWebhookOnlyDecodesAnExactWakeIdentity(t *testing.T) {
	t.Parallel()
	connection := githubconnection.Connection{
		ID: ids.New(githubconnection.IDKind), Scope: githubconnection.Scope{
			Kind: ids.KindProject, ID: ids.New(ids.KindProject),
		},
		InstallationID: 11, Generation: 3,
	}
	want := gitdelivery.PullRequestWake{Source: gitdelivery.PullRequestWakeSource{
		ConnectionID: connection.ID, ConnectionScopeKind: connection.Scope.Kind, ConnectionScopeID: connection.Scope.ID,
		ConnectionGeneration: 3, InstallationID: 11, RepositoryID: 12,
	}, Number: 4}
	for _, input := range []struct {
		action      string
		install     int64
		base        int64
		innerNumber int64
		status      int
	}{
		{"opened", 11, 12, 4, http.StatusAccepted},
		{"reopened", 11, 12, 4, http.StatusAccepted},
		{"synchronize", 11, 12, 4, http.StatusAccepted},
		{"edited", 11, 12, 4, http.StatusAccepted},
		{"closed", 11, 12, 4, http.StatusAccepted},
		{"labeled", 11, 12, 4, http.StatusNoContent},
		{"closed", 13, 12, 4, http.StatusUnauthorized},
		{"closed", 11, 13, 4, http.StatusUnauthorized},
		{"closed", 11, 12, 5, http.StatusBadRequest},
	} {
		// A fork, fake commit and claimed transition state are irrelevant to
		// which current provider object the worker must read.
		body := fmt.Appendf(nil,
			`{"action":%q,"installation":{"id":%d},"repository":{"id":12},"number":4,`+
				`"pull_request":{"number":%d,"state":"invented","base":{"repo":{"id":%d}},`+
				`"head":{"ref":"untrusted","sha":"fake","repo":{"id":999}}}}`,
			input.action, input.install, input.innerNumber, input.base,
		)
		status, wake := decodePullRequestWake(body, connection)
		if status != input.status || (status == http.StatusAccepted && wake != want) {
			t.Fatalf(
				"decode %s returned status %d wake %+v, wanted status %d",
				input.action,
				status,
				wake,
				input.status,
			)
		}
		if status != http.StatusAccepted && wake != (gitdelivery.PullRequestWake{}) {
			t.Fatal("rejected webhook produced a wake")
		}
	}
}
