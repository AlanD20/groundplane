package gitdeliveryoperator

import (
	"context"
	"net/http"
	"net/url"
	"time"

	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	api "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type RegistrationOperator struct {
	delivery *Operator
	cipher   githubconnection.Cipher
	origin   string
}

func NewRegistrationOperator(
	delivery *Operator,
	cipher githubconnection.Cipher,
	origin string,
) (*RegistrationOperator, error) {
	if delivery == nil || cipher == nil {
		return nil, errs.New(errs.KindInternal, "GitHub App registration dependencies are incomplete")
	}
	configuredOrigin, err := githubapp.RegistrationOrigin(origin)
	if err != nil {
		return nil, err
	}
	return &RegistrationOperator{delivery: delivery, cipher: cipher, origin: configuredOrigin}, nil
}

// AllowsBrowserRequest matches the explicitly configured browser origin even
// when a private HTTPS frontend sends plain HTTP to the Controller. The
// frontend must preserve Host. Forwarded headers carry no authority.
func (operator *RegistrationOperator) AllowsBrowserRequest(origin, host, fetchSite string) bool {
	if fetchSite != "" && fetchSite != "same-origin" || origin != "" && origin != operator.origin {
		return false
	}
	configured, err := url.Parse(operator.origin)
	return err == nil && host == configured.Host
}

func (operator *RegistrationOperator) BrowserOrigin() string {
	return operator.origin
}

func publicRegistration(record githubconnection.Registration) api.GitHubAppRegistration {
	view := api.GitHubAppRegistration{
		ID: record.Identity.ID, Scope: publicScope(record.Identity.Scope),
		Phase: string(record.Phase), ExpiresAt: record.ExpiresAt,
	}
	if record.Credentials != nil {
		view.AppSlug = record.Credentials.Binding.App.Slug
		view.InstallURL = "https://github.com/apps/" + view.AppSlug + "/installations/new"
	}
	if record.Receipt != nil {
		view.ConnectionID = record.Receipt.ConnectionID
	}
	return view
}

func (operator *RegistrationOperator) Status(
	ctx context.Context, scope api.GitHubConnectionScope, id string,
) (api.GitHubAppRegistration, error) {
	identity := githubconnection.RegistrationIdentity{ID: id, Scope: connectionScope(scope)}
	record, err := operator.delivery.connections.GetRegistration(ctx, identity)
	if err != nil {
		return api.GitHubAppRegistration{}, err
	}
	defer wipeRegistration(record.Record)
	return publicRegistration(record.Record), nil
}

func (operator *RegistrationOperator) Cancel(
	ctx context.Context, scope api.GitHubConnectionScope, id, key string,
) error {
	identity := githubconnection.RegistrationIdentity{ID: id, Scope: connectionScope(scope)}
	request := mutation{
		scope: scope.Kind, scopeID: scope.ID, method: http.MethodDelete, route: registrationRoute + "/{id}",
		key: key, path: []requestidempotency.PathBinding{pathBinding("id", id)}, status: http.StatusNoContent,
	}
	connections := operator.delivery.connections
	_, err := operator.delivery.mutate(ctx, request, func(publish publish) (int64, error) {
		record, err := connections.GetRegistration(ctx, identity)
		if err != nil {
			return 0, err
		}
		defer wipeRegistration(record.Record)
		cancelled, err := connections.CancelRegistration(ctx, identity, record.Revision, time.Now().UTC(),
			func(githubconnection.Registration) ([]keyvalue.Condition, []keyvalue.Mutation, error) {
				return publish(nil)
			},
		)
		return cancelled.Revision, err
	}, nil)
	return err
}

func wipeRegistration(record githubconnection.Registration) {
	if record.Launch != nil {
		clear(record.Launch.Ciphertext)
	}
	if record.Credentials != nil {
		clear(record.Credentials.Ciphertext)
	}
}
