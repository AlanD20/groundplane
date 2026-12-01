package gitdeliveryoperator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/url"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	api "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const registrationRoute = "/github-app-registrations"

const RegistrationLaunchPath = "/github/app-registration/launch"

type registrationLaunchEnvelope struct {
	Identity      githubconnection.RegistrationIdentity `json:"identity"`
	ConsoleOrigin string                                `json:"console_origin"`
	Token         string                                `json:"token"`
}

func (operator *RegistrationOperator) Begin(
	ctx context.Context, input api.GitHubAppRegistrationBeginRequest, origin, key string,
) (api.GitHubAppRegistrationLaunch, error) {
	if origin == "" {
		origin = operator.origins[0]
	}
	if !operator.configuredOrigin(origin) {
		return api.GitHubAppRegistrationLaunch{}, errs.New(
			errs.KindRequestForbidden,
			"Open the configured private Console URL to create a GitHub App",
		)
	}
	owner := connectionScope(input.Scope)
	_, guards, err := operator.delivery.resolveOwner(ctx, owner)
	if err != nil {
		return api.GitHubAppRegistrationLaunch{}, err
	}
	body, err := json.Marshal(struct {
		api.GitHubAppRegistrationBeginRequest
		ConsoleOrigin string `json:"console_origin"`
	}{GitHubAppRegistrationBeginRequest: input, ConsoleOrigin: origin})
	request := mutation{
		scope: input.Scope.Kind, scopeID: input.Scope.ID, method: http.MethodPost, route: registrationRoute,
		key: key, body: canonicalMutationBody{json: body, err: err}, status: http.StatusCreated,
	}
	response, err := operator.delivery.mutate(ctx, request, func(publish publish) (int64, error) {
		return operator.createLaunch(ctx, owner, guards, input, origin, publish)
	}, nil)
	if err != nil {
		return api.GitHubAppRegistrationLaunch{}, err
	}
	var registration api.GitHubAppRegistration
	if json.Unmarshal(response.Body, &registration) != nil {
		return api.GitHubAppRegistrationLaunch{}, errs.New(
			errs.KindInternal,
			"GitHub App registration receipt is invalid",
		)
	}
	return operator.readLaunch(ctx, githubconnection.RegistrationIdentity{ID: registration.ID, Scope: owner}, origin)
}

func (operator *RegistrationOperator) createLaunch(
	ctx context.Context, owner githubconnection.Scope, guards []keyvalue.Condition,
	input api.GitHubAppRegistrationBeginRequest, origin string, publish publish,
) (int64, error) {
	form, err := githubapp.BuildRegistrationForm(githubapp.RegistrationFormInput{
		AppName: input.Name, ConsoleOrigin: origin, Account: githubapp.RegistrationAccount(input.Account),
		Organization: input.Organization, Previews: input.Previews,
	})
	if err != nil {
		return 0, err
	}
	token, err := newRegistrationToken()
	if err != nil {
		return 0, err
	}
	identity := githubconnection.RegistrationIdentity{ID: ids.New(githubconnection.RegistrationIDKind), Scope: owner}
	protected, err := operator.sealLaunch(ctx, identity, origin, token)
	if err != nil {
		return 0, err
	}
	defer clear(protected.Ciphertext)
	account := githubconnection.RegistrationAccount{Kind: githubconnection.GitHubUser}
	if input.Account == string(githubapp.OrganizationRegistration) {
		account = githubconnection.RegistrationAccount{
			Kind:         githubconnection.GitHubOrganization,
			Organization: input.Organization,
		}
	}
	now := time.Now().UTC()
	created, err := operator.delivery.connections.CreateRegistration(ctx, githubconnection.RegistrationBegin{
		Identity: identity, Name: input.Name, Account: account, Previews: input.Previews,
		ManifestDigest: sha256.Sum256([]byte(form.ManifestJSON)), Launch: &protected,
		At: now, ExpiresAt: now.Add(githubconnection.MaximumRegistrationLifetime),
	}, guards, func(record githubconnection.Registration) ([]keyvalue.Condition, []keyvalue.Mutation, error) {
		return publish(publicRegistration(record))
	})
	wipeRegistration(created.Record)
	return created.Revision, err
}

func (operator *RegistrationOperator) readLaunch(
	ctx context.Context,
	identity githubconnection.RegistrationIdentity,
	origin string,
) (api.GitHubAppRegistrationLaunch, error) {
	current, err := operator.delivery.connections.GetRegistration(ctx, identity)
	if err != nil {
		return api.GitHubAppRegistrationLaunch{}, err
	}
	record := current.Record
	defer wipeRegistration(record)
	result := api.GitHubAppRegistrationLaunch{Registration: publicRegistration(record)}
	if record.Launch == nil || !time.Now().Before(record.ExpiresAt) {
		return result, nil
	}
	plaintext, err := operator.cipher.Open(ctx, record.Launch.Ciphertext)
	defer clear(plaintext)
	if err != nil {
		return api.GitHubAppRegistrationLaunch{}, err
	}
	var envelope registrationLaunchEnvelope
	if json.Unmarshal(plaintext, &envelope) != nil || envelope.Identity != identity ||
		envelope.ConsoleOrigin != origin ||
		!validRegistrationChallenge(envelope.Token) ||
		sha256.Sum256([]byte(envelope.Token)) != record.Launch.Digest {
		return api.GitHubAppRegistrationLaunch{}, errs.New(errs.KindInternal, "GitHub App browser launch is invalid")
	}
	query := url.Values{
		"id":         {identity.ID},
		"scope_kind": {result.Registration.Scope.Kind},
		"scope_id":   {identity.Scope.ID},
	}
	result.BrowserURL = envelope.ConsoleOrigin + RegistrationLaunchPath + "?" + query.Encode() + "#" + envelope.Token
	return result, nil
}

func (operator *RegistrationOperator) sealLaunch(
	ctx context.Context,
	identity githubconnection.RegistrationIdentity,
	origin, token string,
) (githubconnection.RegistrationLaunchProof, error) {
	plaintext, err := json.Marshal(registrationLaunchEnvelope{Identity: identity, ConsoleOrigin: origin, Token: token})
	defer clear(plaintext)
	if err != nil {
		return githubconnection.RegistrationLaunchProof{}, errs.New(
			errs.KindInternal,
			"Could not encode GitHub App browser launch",
		)
	}
	ciphertext, err := operator.cipher.Seal(ctx, plaintext)
	if err != nil {
		clear(ciphertext)
		return githubconnection.RegistrationLaunchProof{}, err
	}
	return githubconnection.RegistrationLaunchProof{Digest: sha256.Sum256([]byte(token)), Ciphertext: ciphertext}, nil
}
