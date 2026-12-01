package apiclient

import (
	"bytes"
	"context"
	"encoding/base64"
	"net/http"
	"net/netip"
	"net/url"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	"github.com/AlanD20/groundplane/internal/common/controllerendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const githubAppRegistrationsPath = "/api/v1/github-app-registrations"

func (c *Client) BeginGitHubAppRegistration(
	ctx context.Context, input apiTypes.GitHubAppRegistrationBeginRequest, key string,
) (apiTypes.GitHubAppRegistrationLaunch, error) {
	key, err := gitIdempotencyKey(key)
	if err != nil {
		return apiTypes.GitHubAppRegistrationLaunch{}, err
	}
	body, err := gitRequestBody(input)
	if err != nil {
		return apiTypes.GitHubAppRegistrationLaunch{}, err
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.GitHubAppRegistrationLaunch{}, err
	}
	response, err := client.GithubAppRegistrationBeginWithBodyWithResponse(
		ctx, &generated.GithubAppRegistrationBeginParams{IdempotencyKey: key},
		"application/json", bytes.NewReader(body),
	)
	if err != nil {
		return apiTypes.GitHubAppRegistrationLaunch{}, generatedCallError(
			ctx,
			http.MethodPost,
			githubAppRegistrationsPath,
			err,
		)
	}
	defer clear(response.Body)
	launch, err := decodeGitResponse[apiTypes.GitHubAppRegistrationLaunch](
		http.MethodPost, githubAppRegistrationsPath, response.HTTPResponse, response.Body, http.StatusCreated,
	)
	if err != nil {
		return apiTypes.GitHubAppRegistrationLaunch{}, err
	}
	if launch.Registration.Scope != input.Scope || ids.Validate("ghr", launch.Registration.ID) != nil {
		return apiTypes.GitHubAppRegistrationLaunch{}, errs.New(
			errs.KindInternal,
			"Controller returned a different GitHub App registration scope or an invalid ID",
		)
	}
	if launch.BrowserURL != "" && !validGitHubAppRegistrationLaunchURL(launch) {
		return apiTypes.GitHubAppRegistrationLaunch{}, errs.New(
			errs.KindInternal,
			"Controller returned an invalid private GitHub App browser link",
		)
	}
	return launch, nil
}

func (c *Client) ShowGitHubAppRegistration(
	ctx context.Context, scope apiTypes.GitHubConnectionScope, id string,
) (apiTypes.GitHubAppRegistration, error) {
	path, err := githubAppRegistrationPath(id)
	if err != nil {
		return apiTypes.GitHubAppRegistration{}, err
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.GitHubAppRegistration{}, err
	}
	response, err := client.GithubAppRegistrationShowWithResponse(ctx, id, &generated.GithubAppRegistrationShowParams{
		ScopeKind: generated.GithubAppRegistrationShowParamsScopeKind(scope.Kind), ScopeId: scope.ID,
	})
	if err != nil {
		return apiTypes.GitHubAppRegistration{}, generatedCallError(ctx, http.MethodGet, path, err)
	}
	return decodeGitResponse[apiTypes.GitHubAppRegistration](
		http.MethodGet,
		path,
		response.HTTPResponse,
		response.Body,
		http.StatusOK,
	)
}

func (c *Client) ListGitHubAppRegistrationInstallations(
	ctx context.Context, scope apiTypes.GitHubConnectionScope, id string, limit int, cursor string,
) (apiTypes.GitHubAppRegistrationInstallations, error) {
	path, err := githubAppRegistrationPath(id)
	if err != nil {
		return apiTypes.GitHubAppRegistrationInstallations{}, err
	}
	path += "/installations"
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.GitHubAppRegistrationInstallations{}, err
	}
	response, err := client.GithubAppRegistrationInstallationsWithResponse(
		ctx,
		id,
		&generated.GithubAppRegistrationInstallationsParams{
			ScopeKind: generated.GithubAppRegistrationInstallationsParamsScopeKind(scope.Kind), ScopeId: scope.ID,
			Limit: gitPageLimit(limit), Cursor: optionalServiceString(cursor),
		},
	)
	if err != nil {
		return apiTypes.GitHubAppRegistrationInstallations{}, generatedCallError(ctx, http.MethodGet, path, err)
	}
	return decodeGitResponse[apiTypes.GitHubAppRegistrationInstallations](
		http.MethodGet,
		path,
		response.HTTPResponse,
		response.Body,
		http.StatusOK,
	)
}

func (c *Client) ConnectGitHubAppRegistration(
	ctx context.Context, scope apiTypes.GitHubConnectionScope, id string, installationID int64, key string,
) (apiTypes.GitHubConnection, error) {
	path, err := githubAppRegistrationPath(id)
	if err != nil {
		return apiTypes.GitHubConnection{}, err
	}
	path += "/connect"
	key, err = gitIdempotencyKey(key)
	if err != nil {
		return apiTypes.GitHubConnection{}, err
	}
	body, err := gitRequestBody(apiTypes.GitHubAppRegistrationConnectRequest{InstallationID: installationID})
	if err != nil {
		return apiTypes.GitHubConnection{}, err
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.GitHubConnection{}, err
	}
	response, err := client.GithubAppRegistrationConnectWithBodyWithResponse(
		ctx,
		id,
		&generated.GithubAppRegistrationConnectParams{
			ScopeKind: generated.GithubAppRegistrationConnectParamsScopeKind(
				scope.Kind,
			), ScopeId: scope.ID, IdempotencyKey: key,
		},
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return apiTypes.GitHubConnection{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	return decodeGitResponse[apiTypes.GitHubConnection](
		http.MethodPost,
		path,
		response.HTTPResponse,
		response.Body,
		http.StatusCreated,
	)
}

func (c *Client) CancelGitHubAppRegistration(
	ctx context.Context, scope apiTypes.GitHubConnectionScope, id string, key string,
) error {
	path, err := githubAppRegistrationPath(id)
	if err != nil {
		return err
	}
	key, err = gitIdempotencyKey(key)
	if err != nil {
		return err
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return err
	}
	response, err := client.GithubAppRegistrationCancelWithResponse(
		ctx,
		id,
		&generated.GithubAppRegistrationCancelParams{
			ScopeKind: generated.GithubAppRegistrationCancelParamsScopeKind(
				scope.Kind,
			), ScopeId: scope.ID, IdempotencyKey: key,
		},
	)
	if err != nil {
		return generatedCallError(ctx, http.MethodDelete, path, err)
	}
	return generatedResponseError(http.MethodDelete, path, response.HTTPResponse, response.Body, http.StatusNoContent)
}

func githubAppRegistrationPath(id string) (string, error) {
	if err := ids.Validate("ghr", id); err != nil {
		return "", errs.New(
			errs.KindValidationFailed,
			"use the registration ID returned by GitHub App registration begin",
		)
	}
	return githubAppRegistrationsPath + "/" + id, nil
}

func validGitHubAppRegistrationLaunchURL(result apiTypes.GitHubAppRegistrationLaunch) bool {
	raw := result.BrowserURL
	if len(raw) > 1024 {
		return false
	}
	launch, err := url.Parse(raw)
	if err != nil || (launch.Scheme != "http" && launch.Scheme != "https") || launch.User != nil ||
		launch.Opaque != "" || launch.Path != "/github/app-registration/launch" || launch.RawPath != "" ||
		launch.RawFragment != "" || launch.String() != raw {
		return false
	}
	registration := result.Registration
	query := url.Values{
		"id":         {registration.ID},
		"scope_kind": {registration.Scope.Kind},
		"scope_id":   {registration.Scope.ID},
	}
	if launch.RawQuery != query.Encode() {
		return false
	}
	var token [32]byte
	defer clear(token[:])
	if len(launch.Fragment) != base64.RawURLEncoding.EncodedLen(len(token)) {
		return false
	}
	if size, err := base64.RawURLEncoding.Strict().Decode(token[:], []byte(launch.Fragment)); err != nil ||
		size != len(token) {
		return false
	}
	host := launch.Hostname()
	if host == "localhost" {
		return true
	}
	address, err := netip.ParseAddr(host)
	return err == nil && address.Is4() &&
		(address.IsLoopback() || address.IsPrivate() || controllerendpoint.IsTailnet(address))
}
