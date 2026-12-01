package gitdeliveryoperator

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"time"

	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	api "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type RegistrationOperator struct {
	delivery     *Operator
	cipher       githubconnection.Cipher
	origins      []string
	originByHost map[string]string
}

const maximumRegistrationOrigins = 8

func NewRegistrationOperator(
	delivery *Operator,
	cipher githubconnection.Cipher,
	primary string,
	additional ...string,
) (*RegistrationOperator, error) {
	if delivery == nil || cipher == nil {
		return nil, errs.New(errs.KindInternal, "GitHub App registration dependencies are incomplete")
	}
	if len(additional) >= maximumRegistrationOrigins {
		return nil, errs.New(errs.KindValidationFailed, "Configure at most eight private Console origins")
	}
	operator := &RegistrationOperator{
		delivery: delivery, cipher: cipher,
		origins: make([]string, 0, len(additional)+1), originByHost: make(map[string]string, len(additional)+1),
	}
	for _, configured := range slices.Concat([]string{primary}, additional) {
		origin, err := githubapp.RegistrationOrigin(configured)
		if err != nil {
			return nil, err
		}
		// RegistrationOrigin returns an HTTP(S) scheme followed by a canonical authority.
		endpoint, err := url.Parse(origin)
		if err != nil || endpoint.Host == "" {
			return nil, errs.New(errs.KindValidationFailed, "Private Console origin is invalid")
		}
		if operator.originByHost[endpoint.Host] != "" {
			return nil, errs.New(errs.KindValidationFailed, "Private Console origins must use distinct hosts and ports")
		}
		operator.origins = append(operator.origins, origin)
		operator.originByHost[endpoint.Host] = origin
	}
	return operator, nil
}

// AllowsBrowserRequest matches the explicitly configured browser origin even
// when a private HTTPS frontend sends plain HTTP to the Controller. The
// frontend must preserve Host. Forwarded headers carry no authority.
func (operator *RegistrationOperator) AllowsBrowserRequest(origin, host, fetchSite string) bool {
	configured := operator.originByHost[host]
	return configured != "" && (origin == "" || origin == configured) && (fetchSite == "" || fetchSite == "same-origin")
}

func (operator *RegistrationOperator) BrowserOrigins() []string {
	return slices.Clone(operator.origins)
}

func (operator *RegistrationOperator) configuredOrigin(origin string) bool {
	return origin != "" && slices.Contains(operator.origins, origin)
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
