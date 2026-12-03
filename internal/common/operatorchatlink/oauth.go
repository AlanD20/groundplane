// Package operatorchatlink implements the OpenAI open-source ChatGPT plan
// sign-in protocol. Callers own the browser, host identity, and storage.
package operatorchatlink

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	CallbackPath    = "/auth/callback"
	issuer          = "https://auth.openai.com"
	authorizeURL    = issuer + "/api/accounts/authorize"
	tokenURL        = issuer + "/api/accounts/oauth/token"
	revokeURL       = issuer + "/api/accounts/oauth/revoke"
	jwksURL         = issuer + "/.well-known/jwks.json"
	resource        = "https://api.openai.com/v1"
	modelsURL       = resource + "/models"
	dynamicClientID = "dynamic_agent_client"
	requestedScopes = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
	maxTokenBytes   = 64 << 10
	attemptLifetime = 10 * time.Minute
	maxAccessLife   = time.Hour
)

// Credentials belongs in protected runtime storage or an authenticated
// transfer. It contains live tokens and must never be logged.
type Credentials struct {
	Issuer       string    `json:"issuer"`
	Subject      string    `json:"subject"`
	ClientID     string    `json:"client_id"`
	Email        string    `json:"email,omitempty"`
	AccessToken  string    `json:"access_token"`
	RefreshToken string    `json:"refresh_token"`
	IDToken      string    `json:"id_token"`
	Scopes       []string  `json:"scopes"`
	ExpiresAt    time.Time `json:"expires_at"`
}

func (Credentials) String() string   { return "ChatGPT credentials [redacted]" }
func (Credentials) GoString() string { return "ChatGPT credentials [redacted]" }

// Attempt holds one local browser authorization transaction.
type Attempt struct {
	redirectURI string
	state       string
	nonce       string
	verifier    string
	clientID    string
	subject     string
	expiresAt   time.Time
	consumed    atomic.Bool
}

func (*Attempt) String() string   { return "ChatGPT sign-in attempt [redacted]" }
func (*Attempt) GoString() string { return "ChatGPT sign-in attempt [redacted]" }

func NewHostID() string {
	var random [16]byte
	_, _ = rand.Read(random[:])
	random[6] = (random[6] & 0x0f) | 0x40
	random[8] = (random[8] & 0x3f) | 0x80
	return fmt.Sprintf("urn:uuid:%x-%x-%x-%x-%x", random[:4], random[4:6], random[6:8], random[8:10], random[10:])
}

func validHostID(id string) bool {
	if thumbprint, found := strings.CutPrefix(id, "urn:ietf:params:oauth:jwk-thumbprint:sha-256:"); found {
		raw, err := base64.RawURLEncoding.Strict().DecodeString(thumbprint)
		return err == nil && len(raw) == sha256.Size && base64.RawURLEncoding.EncodeToString(raw) == thumbprint
	}
	value, found := strings.CutPrefix(id, "urn:uuid:")
	if !found || len(value) != 36 || value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return false
	}
	raw, err := hex.DecodeString(strings.ReplaceAll(value, "-", ""))
	return err == nil && len(raw) == 16 && raw[6]>>4 == 4 && raw[8]>>6 == 2
}

func Begin(hostID, redirectURI string, previous *Credentials) (*Attempt, string, error) {
	if !validHostID(hostID) || !validRedirectURI(redirectURI) {
		return nil, "", errs.New(
			errs.KindValidationFailed,
			"ChatGPT sign-in requires a stable host ID and a local loopback callback",
		)
	}
	attempt := &Attempt{
		redirectURI: redirectURI, state: randomValue(), nonce: randomValue(), verifier: randomValue(),
		clientID: dynamicClientID, expiresAt: time.Now().Add(attemptLifetime),
	}
	if previous != nil {
		if previous.Issuer != issuer || !validIssuedClient(previous.ClientID) || !validOpaque(previous.Subject, 1024) {
			return nil, "", errs.New(errs.KindValidationFailed, "Saved ChatGPT registration is invalid")
		}
		attempt.clientID, attempt.subject = previous.ClientID, previous.Subject
	}
	challenge := sha256.Sum256([]byte(attempt.verifier))
	query := url.Values{
		"client_id": {attempt.clientID}, "ext_agent_host_id": {hostID},
		"redirect_uri": {redirectURI}, "response_type": {"code"}, "resource": {resource},
		"scope": {requestedScopes}, "state": {attempt.state}, "nonce": {attempt.nonce},
		"code_challenge": {base64.RawURLEncoding.EncodeToString(challenge[:])}, "code_challenge_method": {"S256"},
	}
	if previous == nil {
		query.Set("agent_name_hint", "Groundplane")
	} else if !hasPlanScopes(previous.Scopes) {
		query.Set("prompt", "consent")
	}
	return attempt, authorizeURL + "?" + query.Encode(), nil
}

func validRedirectURI(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "http" || parsed.Hostname() != "127.0.0.1" ||
		parsed.User != nil || parsed.Path != CallbackPath || parsed.RawPath != "" || parsed.ForceQuery ||
		parsed.RawQuery != "" || parsed.Fragment != "" || strings.Contains(raw, "#") {
		return false
	}
	port, err := strconv.Atoi(parsed.Port())
	return err == nil && port > 0 && port <= 65535 && raw == "http://127.0.0.1:"+strconv.Itoa(port)+CallbackPath
}

func randomValue() string {
	var entropy [32]byte
	_, _ = rand.Read(entropy[:])
	return base64.RawURLEncoding.EncodeToString(entropy[:])
}

func (client *Client) Complete(ctx context.Context, attempt *Attempt, callback url.Values) (Credentials, error) {
	if attempt == nil || !time.Now().Before(attempt.expiresAt) || len(callback["state"]) != 1 ||
		subtle.ConstantTimeCompare([]byte(attempt.state), []byte(callback.Get("state"))) != 1 ||
		!attempt.consumed.CompareAndSwap(false, true) {
		return Credentials{}, errs.New(
			errs.KindRequestForbidden,
			"ChatGPT sign-in attempt is invalid, expired, or already used",
		)
	}
	if len(callback["error"]) != 0 {
		return Credentials{}, errs.New(errs.KindRequestForbidden, "ChatGPT sign-in was not authorized")
	}
	if len(callback["iss"]) > 0 && (len(callback["iss"]) != 1 || callback.Get("iss") != issuer) {
		return Credentials{}, invalidSignIn()
	}
	code, callbackClient := callback.Get("code"), callback.Get("client_id")
	if len(callback["code"]) != 1 || !validOpaque(code, 8192) || len(callback["client_id"]) > 1 {
		return Credentials{}, invalidSignIn()
	}
	clientID := attempt.clientID
	if clientID == dynamicClientID {
		clientID = callbackClient
	} else if len(callback["client_id"]) == 1 && callbackClient != clientID {
		return Credentials{}, invalidSignIn()
	}
	if !validIssuedClient(clientID) {
		return Credentials{}, invalidSignIn()
	}
	tokens, err := client.exchange(ctx, url.Values{
		"grant_type": {"authorization_code"}, "client_id": {clientID}, "code": {code},
		"code_verifier": {attempt.verifier}, "redirect_uri": {attempt.redirectURI}, "resource": {resource},
	})
	if err != nil {
		return Credentials{}, err
	}
	identity, err := client.verifyIdentity(ctx, tokens.IDToken, clientID, attempt.nonce, tokens.AccessToken)
	if err != nil {
		return Credentials{}, err
	}
	if attempt.subject != "" && attempt.subject != identity.Subject {
		return Credentials{}, invalidSignIn()
	}
	credentials := Credentials{
		Issuer:   issuer,
		ClientID: clientID,
		Subject:  identity.Subject,
		Email:    identity.verifiedEmail(),
	}
	return tokens.credentials(credentials, false)
}

func validIssuedClient(value string) bool {
	if !validOpaque(value, 256) || value == dynamicClientID {
		return false
	}
	for _, character := range value {
		if !(character >= 'A' && character <= 'Z' || character >= 'a' && character <= 'z' ||
			character >= '0' && character <= '9' || character == '_' || character == '-') {
			return false
		}
	}
	return true
}

func validOpaque(value string, limit int) bool {
	return value != "" && len(value) <= limit &&
		strings.IndexFunc(value, func(r rune) bool { return r < '!' || r > '~' }) == -1
}

func hasPlanScopes(scopes []string) bool {
	return slices.Contains(scopes, "resource.invoke") && slices.Contains(scopes, "chatgpt.tokens.use.direct")
}

func invalidSignIn() error {
	return errs.New(errs.KindRequestForbidden, "ChatGPT sign-in could not be verified")
}

func missingPlanConsent() error {
	return errs.New(errs.KindRequestForbidden, "ChatGPT plan usage was not granted")
}
