package operatorchatlink

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	maxProviderReply     = 512 << 10
	maxModelCatalogReply = 4 << 20
	maxErrorReply        = 16 << 10
)

type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

type Client struct {
	http HTTPDoer
}

func NewClient(doer HTTPDoer) *Client {
	if doer == nil {
		doer = &http.Client{
			Timeout:       15 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	return &Client{http: doer}
}

type tokenResponse struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	IDToken      string `json:"id_token"`
	TokenType    string `json:"token_type"`
	Scope        string `json:"scope"`
	ExpiresIn    int    `json:"expires_in"`
}

func (tokens tokenResponse) credentials(previous Credentials, refreshing bool) (Credentials, error) {
	scopes := strings.Fields(tokens.Scope)
	if refreshing && tokens.Scope == "" {
		scopes = slices.Clone(previous.Scopes)
	}
	if !hasPlanScopes(scopes) {
		if !refreshing {
			// A validated identity can seed explicit re-consent with the same
			// issued client. It contains no token eligible for inference.
			return previous, missingPlanConsent()
		}
		return Credentials{}, missingPlanConsent()
	}
	if !validScopes(scopes) || !strings.EqualFold(tokens.TokenType, "Bearer") ||
		tokens.ExpiresIn <= 0 || tokens.ExpiresIn > int(maxAccessLife/time.Second) ||
		!validOpaque(tokens.AccessToken, maxTokenBytes) || !validOpaque(tokens.RefreshToken, maxTokenBytes) ||
		tokens.RefreshToken == previous.RefreshToken {
		return Credentials{}, invalidSignIn()
	}
	slices.Sort(scopes)
	previous.AccessToken = tokens.AccessToken
	previous.RefreshToken = tokens.RefreshToken
	if tokens.IDToken != "" {
		previous.IDToken = tokens.IDToken
	}
	previous.Scopes = scopes
	previous.ExpiresAt = time.Now().UTC().Add(time.Duration(tokens.ExpiresIn) * time.Second)
	return previous, nil
}

func validScopes(scopes []string) bool {
	if len(scopes) > 32 || !hasPlanScopes(scopes) {
		return false
	}
	seen := make(map[string]bool)
	for _, scope := range scopes {
		if !validOpaque(scope, 128) || seen[scope] {
			return false
		}
		seen[scope] = true
	}
	return true
}

func (client *Client) exchange(ctx context.Context, values url.Values) (tokenResponse, error) {
	var tokens tokenResponse
	err := client.request(ctx, http.MethodPost, tokenURL, values, "", &tokens)
	return tokens, err
}

// ValidateTransfer checks the signed account identity and declared inference
// grant in a protected handoff. Models verifies access with the provider.
func (client *Client) ValidateTransfer(ctx context.Context, credentials Credentials) error {
	now := time.Now()
	if !credentials.validBinding() || !validScopes(credentials.Scopes) ||
		!validOpaque(credentials.AccessToken, maxTokenBytes) || !now.Before(credentials.ExpiresAt) ||
		credentials.ExpiresAt.After(now.Add(maxAccessLife+30*time.Second)) {
		return invalidSignIn()
	}
	identity, err := client.verifyIdentity(ctx, credentials.IDToken, credentials.ClientID, "", credentials.AccessToken)
	if err != nil {
		return err
	}
	if credentials.Subject != identity.Subject || credentials.Email != identity.verifiedEmail() {
		return invalidSignIn()
	}
	return nil
}

func (credentials Credentials) validBinding() bool {
	return credentials.Issuer == issuer && validIssuedClient(credentials.ClientID) &&
		validOpaque(credentials.Subject, 1024) && validOpaque(credentials.RefreshToken, maxTokenBytes)
}

// Refresh returns one rotated credential set. The caller serializes refreshes
// per registration and saves the returned set atomically.
func (client *Client) Refresh(ctx context.Context, previous Credentials) (Credentials, error) {
	if !previous.validBinding() || !validScopes(previous.Scopes) {
		return Credentials{}, invalidSignIn()
	}
	tokens, err := client.exchange(ctx, url.Values{
		"grant_type": {"refresh_token"}, "client_id": {previous.ClientID},
		"refresh_token": {previous.RefreshToken}, "resource": {resource},
	})
	if err != nil {
		return Credentials{}, err
	}
	// A refresh does not change the account. Keep the original validated ID
	// token as a sign-in hint and avoid dependencies after OpenAI rotates the
	// refresh token. Only the access, refresh, scope, and expiry set is renewed.
	tokens.IDToken = ""
	return tokens.credentials(previous, true)
}

func (client *Client) Revoke(ctx context.Context, credentials Credentials) error {
	if !credentials.validBinding() {
		return invalidSignIn()
	}
	return client.request(ctx, http.MethodPost, revokeURL, url.Values{
		"token": {credentials.RefreshToken}, "token_type_hint": {"refresh_token"},
		"client_id": {credentials.ClientID},
	}, "", nil)
}

type Model struct {
	Slug        string `json:"slug"`
	DisplayName string `json:"display_name"`
}

func (client *Client) Models(ctx context.Context, accessToken string) ([]Model, error) {
	if !validOpaque(accessToken, maxTokenBytes) {
		return nil, invalidSignIn()
	}
	var response struct {
		Models []struct {
			Model
			Visibility string `json:"visibility"`
		} `json:"models"`
	}
	if err := client.request(ctx, http.MethodGet, modelsURL, nil, accessToken, &response); err != nil {
		return nil, err
	}
	if response.Models == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "OpenAI's response did not include a ChatGPT model catalog")
	}
	models := make([]Model, 0, len(response.Models))
	for _, item := range response.Models {
		if item.Visibility != "list" || !validOpaque(item.Slug, 256) {
			continue
		}
		if !validDisplay(item.DisplayName, 256) {
			item.DisplayName = item.Slug
		}
		models = append(models, item.Model)
	}
	return models, nil
}

func validDisplay(text string, limit int) bool {
	return text != "" && len(text) <= limit && utf8.ValidString(text) &&
		strings.IndexFunc(text, unicode.IsControl) == -1
}

func (client *Client) request(
	ctx context.Context,
	method, endpoint string,
	form url.Values,
	bearer string,
	result any,
) error {
	var body io.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return invalidProviderResponse()
	}
	request.Header.Set("Accept", "application/json")
	if form != nil {
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if bearer != "" {
		request.Header.Set("Authorization", "Bearer "+bearer)
	}
	response, err := client.http.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errs.New(errs.KindRequestUnavailable, "Could not connect to OpenAI")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(response.Body, maxErrorReply))
		return providerError(response.StatusCode, raw)
	}
	if result == nil {
		return nil
	}
	limit := maxProviderReply
	if endpoint == modelsURL {
		limit = maxModelCatalogReply
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, int64(limit)+1))
	if len(raw) > limit && endpoint == modelsURL {
		return errs.New(errs.KindRequestUnavailable, "The OpenAI model catalog exceeded the response size limit")
	}
	if err != nil || len(raw) > limit || json.Unmarshal(raw, result) != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return invalidProviderResponse()
	}
	return nil
}

func providerError(status int, raw []byte) error {
	var response struct {
		Error json.RawMessage `json:"error"`
	}
	var code string
	if json.Unmarshal(raw, &response) == nil {
		if json.Unmarshal(response.Error, &code) != nil {
			var problem struct {
				Code string `json:"code"`
			}
			if json.Unmarshal(response.Error, &problem) == nil {
				code = problem.Code
			}
		}
	}
	if status >= 500 {
		return errs.New(errs.KindRequestUnavailable, "OpenAI is temporarily unavailable")
	}
	if status == http.StatusTooManyRequests {
		return errs.New(errs.KindRequestUnavailable, "OpenAI usage or request limit was reached")
	}
	switch code {
	case "invalid_grant",
		"invalid_refresh_token",
		"token_expired",
		"refresh_token_expired",
		"refresh_token_invalidated",
		"refresh_token_reused":
		return errs.New(errs.KindRequestForbidden, "ChatGPT authorization expired or was revoked. Sign in again.")
	case "invalid_client":
		return errs.New(errs.KindValidationFailed, "OpenAI rejected the registered ChatGPT client")
	case "chatpass_v2_scope_not_authorized", "chatpass_v2_invalid_authorization_context":
		return missingPlanConsent()
	}
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return errs.New(errs.KindRequestForbidden, "OpenAI denied access to ChatGPT plan usage")
	default:
		return errs.Newf(errs.KindRequestUnavailable, "OpenAI returned HTTP %d", status)
	}
}

func invalidProviderResponse() error {
	return errs.New(errs.KindRequestUnavailable, "OpenAI returned an unexpected response")
}
