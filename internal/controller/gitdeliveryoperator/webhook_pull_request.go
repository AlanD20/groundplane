package gitdeliveryoperator

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// PullRequestWakeAdmission provides current durable preview policy guards for
// the recorded source. An empty result explicitly ignores an unconfigured source.
type PullRequestWakeAdmission func(context.Context, gitdelivery.PullRequestWake) ([]keyvalue.Condition, error)

// SetPullRequestWakeAdmission configures the preview source lookup before the
// webhook listener starts.
func (operator *Operator) SetPullRequestWakeAdmission(admit PullRequestWakeAdmission) {
	operator.pullRequestWakeAdmission = admit
}

func (operator *Operator) receivePullRequestWake(
	ctx context.Context,
	body []byte,
	connection githubconnection.Connection,
) int {
	if operator.pullRequestWakeAdmission == nil ||
		(connection.Scope.Kind != ids.KindTenant && connection.Scope.Kind != ids.KindProject) {
		return http.StatusNoContent
	}
	status, wake := decodePullRequestWake(body, connection)
	if status != http.StatusAccepted {
		return status
	}
	policy, err := operator.pullRequestWakeAdmission(ctx, wake)
	if err != nil {
		return webhookFailure(err)
	}
	if len(policy) == 0 {
		return http.StatusNoContent
	}
	positive := false
	for _, guard := range policy {
		positive = positive || (guard.Key != "" && !guard.Prefix && guard.ModRevision > 0)
	}
	if !positive {
		return http.StatusServiceUnavailable
	}
	credentials, err := operator.connections.ActiveFence(ctx, connection.Scope, connection.ID, connection.Generation)
	if err != nil {
		return webhookFailure(err)
	}
	guards := append(credentials, policy...)
	if err := operator.delivery.QueuePullRequestWake(ctx, wake, guards); err != nil {
		return webhookFailure(err)
	}
	return http.StatusAccepted
}

func decodePullRequestWake(body []byte, connection githubconnection.Connection) (int, gitdelivery.PullRequestWake) {
	var event struct {
		Action     string `json:"action"`
		Number     int64  `json:"number"`
		Repository struct {
			ID int64 `json:"id"`
		} `json:"repository"`
		Installation struct {
			ID int64 `json:"id"`
		} `json:"installation"`
		PullRequest struct {
			Number int64 `json:"number"`
			Base   struct {
				Repository struct {
					ID int64 `json:"id"`
				} `json:"repo"`
			} `json:"base"`
		} `json:"pull_request"`
	}
	if err := json.Unmarshal(body, &event); err != nil {
		return http.StatusBadRequest, gitdelivery.PullRequestWake{}
	}
	if event.Installation.ID != connection.InstallationID || event.Repository.ID <= 0 ||
		event.PullRequest.Base.Repository.ID != event.Repository.ID {
		return http.StatusUnauthorized, gitdelivery.PullRequestWake{}
	}
	if event.Number <= 0 || event.Number != event.PullRequest.Number {
		return http.StatusBadRequest, gitdelivery.PullRequestWake{}
	}
	switch event.Action {
	case "opened", "reopened", "synchronize", "edited", "closed":
	default:
		return http.StatusNoContent, gitdelivery.PullRequestWake{}
	}
	return http.StatusAccepted, gitdelivery.PullRequestWake{
		Source: gitdelivery.PullRequestWakeSource{
			ConnectionID: connection.ID, ConnectionScopeKind: connection.Scope.Kind,
			ConnectionScopeID: connection.Scope.ID, ConnectionGeneration: int64(connection.Generation),
			InstallationID: connection.InstallationID, RepositoryID: event.Repository.ID,
		},
		Number: event.Number,
	}
}
