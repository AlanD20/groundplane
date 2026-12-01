package gitdeliveryoperator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	api "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (operator *RegistrationOperator) CheckInstallations(
	ctx context.Context, scope api.GitHubConnectionScope, id string, request keyvalue.PageRequest,
) (api.GitHubAppRegistrationInstallations, error) {
	identity := githubconnection.RegistrationIdentity{ID: id, Scope: connectionScope(scope)}
	record, err := operator.delivery.connections.GetRegistration(ctx, identity)
	if err != nil {
		return api.GitHubAppRegistrationInstallations{}, err
	}
	defer wipeRegistration(record.Record)
	credentials, app, err := operator.openPendingApp(ctx, record.Record)
	if err != nil {
		return api.GitHubAppRegistrationInstallations{}, err
	}
	defer clear(credentials.PrivateKeyPEM)
	client, err := githubapp.New(app.ID, credentials.PrivateKeyPEM)
	if err != nil {
		return api.GitHubAppRegistrationInstallations{}, err
	}
	prefix, page, limit, err := githubCatalogPage(id, request)
	if err != nil {
		return api.GitHubAppRegistrationInstallations{}, err
	}
	installations, more, err := client.AppInstallations(ctx, app, page, limit)
	if err != nil {
		return api.GitHubAppRegistrationInstallations{}, err
	}
	result := api.GitHubAppRegistrationInstallations{
		Installations: make([]api.GitHubAppInstallationChoice, 0, len(installations)),
	}
	for _, installation := range installations {
		choice := api.GitHubAppInstallationChoice{
			ID: installation.ID, Account: installation.Account.Login, AccountType: installation.Account.Type,
			RepositorySelection: installation.RepositorySelection, Eligibility: installation.RegistrationEligibility(app, record.Record.Previews),
		}
		if choice.Eligibility == "eligible" {
			repositories, hasMore, err := client.Repositories(ctx, installation.ID, 1, 10)
			if err != nil {
				return api.GitHubAppRegistrationInstallations{}, err
			}
			if len(repositories) == 0 {
				choice.Eligibility = "no_repositories"
			}
			choice.HasMoreRepositories = hasMore
			for _, repository := range repositories {
				choice.Repositories = append(choice.Repositories, api.GitHubRepository{
					ID: repository.ID, FullName: repository.Owner + "/" + repository.Name,
					DefaultBranch: repository.DefaultBranch, Private: repository.Private,
				})
			}
		}
		result.Installations = append(result.Installations, choice)
	}
	if more {
		result.NextCursor = prefix + strconv.Itoa(page+1)
	}
	return result, nil
}

func (operator *RegistrationOperator) Connect(
	ctx context.Context,
	scope api.GitHubConnectionScope,
	id string,
	input api.GitHubAppRegistrationConnectRequest,
	key string,
) (api.GitHubConnection, error) {
	request := mutation{
		scope: scope.Kind, scopeID: scope.ID, method: http.MethodPost, route: registrationRoute + "/{id}/connect",
		key: key, path: []requestidempotency.PathBinding{pathBinding("id", id)}, body: encodeMutationBody(input), status: http.StatusCreated,
	}
	response, err := operator.delivery.mutate(ctx, request, func(publish publish) (int64, error) {
		return operator.connectRegistration(ctx, scope, id, input, publish)
	}, nil)
	if err != nil {
		return api.GitHubConnection{}, err
	}
	var connection api.GitHubConnection
	if json.Unmarshal(response.Body, &connection) != nil {
		return api.GitHubConnection{}, errs.New(errs.KindInternal, "GitHub App connection receipt is invalid")
	}
	return connection, nil
}

func (operator *RegistrationOperator) connectRegistration(
	ctx context.Context,
	scope api.GitHubConnectionScope,
	id string,
	input api.GitHubAppRegistrationConnectRequest,
	publish publish,
) (int64, error) {
	identity := githubconnection.RegistrationIdentity{ID: id, Scope: connectionScope(scope)}
	if input.InstallationID <= 0 {
		return 0, errs.New(errs.KindValidationFailed, "Choose a GitHub App installation")
	}
	_, guards, err := operator.delivery.resolveOwner(ctx, identity.Scope)
	if err != nil {
		return 0, err
	}
	connections := operator.delivery.connections
	record, err := connections.GetRegistration(ctx, identity)
	if err != nil {
		return 0, err
	}
	defer wipeRegistration(record.Record)
	intent := githubconnection.RegistrationConnectIntent{
		InstallationID: input.InstallationID, RequestDigest: sha256.Sum256([]byte(strconv.FormatInt(input.InstallationID, 10))),
	}
	credentials, app, err := operator.openPendingApp(ctx, record.Record)
	if err != nil {
		return 0, err
	}
	defer clear(credentials.PrivateKeyPEM)
	installation, err := verifyRegistrationInstallation(
		ctx,
		app,
		input.InstallationID,
		record.Record.Previews,
		credentials,
	)
	if err != nil {
		return 0, err
	}
	saved, err := connections.ConnectRegistration(ctx, githubconnection.RegistrationConnectInput{
		Identity: identity, ExpectedRevision: record.Revision, Installation: installation,
		Receipt: githubconnection.RegistrationReceipt{
			Intent:       intent,
			ConnectionID: ids.New(githubconnection.IDKind),
		},
		ProtectedBinding: record.Record.Credentials.Binding, Credentials: credentials, Guards: guards, At: time.Now().UTC(),
	}, func(connection githubconnection.Connection) ([]keyvalue.Condition, []keyvalue.Mutation, error) {
		return publish(publicConnection(connection))
	})
	return saved.Revision, err
}

func verifyRegistrationInstallation(
	ctx context.Context,
	app githubapp.AppIdentity,
	installationID int64,
	previews bool,
	credentials githubconnection.Credentials,
) (githubconnection.VerifiedRegistrationInstallation, error) {
	client, err := githubapp.New(app.ID, credentials.PrivateKeyPEM)
	if err != nil {
		return githubconnection.VerifiedRegistrationInstallation{}, err
	}
	installation, err := client.AppInstallation(ctx, app, installationID)
	if err != nil {
		return githubconnection.VerifiedRegistrationInstallation{}, err
	}
	const invalidInstallation = "Choose an active installation on the reviewed GitHub account with selected repositories and the reviewed permissions"
	if installation.RegistrationEligibility(app, previews) != "eligible" {
		return githubconnection.VerifiedRegistrationInstallation{}, errs.New(
			errs.KindStateConflict,
			invalidInstallation,
		)
	}
	repositories, _, err := client.Repositories(ctx, installation.ID, 1, 1)
	if err != nil {
		return githubconnection.VerifiedRegistrationInstallation{}, err
	}
	if len(repositories) == 0 {
		return githubconnection.VerifiedRegistrationInstallation{}, errs.New(
			errs.KindStateConflict,
			invalidInstallation,
		)
	}
	return githubconnection.VerifiedRegistrationInstallation{
		AppID: app.ID, InstallationID: installation.ID, Account: registrationAccount(installation.Account), VerifiedAt: time.Now().UTC(),
	}, nil
}

func (operator *RegistrationOperator) openPendingApp(
	ctx context.Context, record githubconnection.Registration,
) (githubconnection.Credentials, githubapp.AppIdentity, error) {
	if record.Phase != githubconnection.RegistrationAwaitingInstallation || record.Credentials == nil ||
		!time.Now().Before(record.ExpiresAt) {
		return githubconnection.Credentials{}, githubapp.AppIdentity{}, errs.New(
			errs.KindStateConflict,
			"This GitHub App registration is not awaiting installation",
		)
	}
	app := record.Credentials.Binding.App
	credentials, err := openRegistrationCredentials(ctx, operator.cipher, record.Identity, *record.Credentials)
	if err != nil {
		return githubconnection.Credentials{}, githubapp.AppIdentity{}, err
	}
	return credentials, githubapp.AppIdentity{
		ID: app.ID, Slug: app.Slug,
		Owner: githubapp.AppAccount{ID: app.Owner.ID, Login: app.Owner.Login, Type: string(app.Owner.Kind)},
	}, nil
}
