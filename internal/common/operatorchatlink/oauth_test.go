package operatorchatlink

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

const (
	callbackURI  = "http://127.0.0.1:14581/auth/callback"
	testClientID = "oaiapp_fixture"
	testSubject  = "account-fixture"
	testAccess   = "access-fixture"
	testRefresh  = "refresh-fixture"
	testRotation = "rotated-refresh-fixture"
	testKeyID    = "signing-fixture"
)

type testDoer func(*http.Request) (*http.Response, error)

func (do testDoer) Do(request *http.Request) (*http.Response, error) { return do(request) }

func newTestClient(handler http.HandlerFunc) *Client {
	return NewClient(testDoer(func(request *http.Request) (*http.Response, error) {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response.Result(), nil
	}))
}

func TestModelCatalogAllowsLargeMetadataAndKeepsUsableVisibleModels(t *testing.T) {
	for _, test := range []struct {
		name, padding, wantError string
	}{
		{name: "catalog larger than a token response", padding: strings.Repeat("x", maxProviderReply+1)},
		{name: "catalog over dedicated limit", padding: strings.Repeat("x", maxModelCatalogReply), wantError: "catalog exceeded the response size limit"},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := newTestClient(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.String() != modelsURL || r.Header.Get("Authorization") != "Bearer "+testAccess {
					t.Fatal("requested the catalog outside the authorized provider path")
				}
				_, _ = fmt.Fprintf(
					w,
					`{"models":[{"slug":"bad slug","visibility":"list"},{"slug":"hidden","visibility":"hide"},{"slug":"visible","visibility":"list","metadata":%q}]}`,
					test.padding,
				)
			})
			models, err := client.Models(t.Context(), testAccess)
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) || len(models) != 0 {
					t.Fatalf("oversized model catalog did not fail safely: %v", err)
				}
				return
			}
			if err != nil || len(models) != 1 || models[0] != (Model{Slug: "visible", DisplayName: "visible"}) {
				t.Fatalf("model discovery did not retain the usable visible model: %#v, %v", models, err)
			}
		})
	}
}

func TestSignInTransferRotationModelsAndRevoke(t *testing.T) {
	ctx := t.Context()
	host := NewHostID()
	attempt, address, err := Begin(host, callbackURI, nil)
	if err != nil {
		t.Fatal(err)
	}
	authorize, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}
	query := authorize.Query()
	if authorize.Scheme+"://"+authorize.Host+authorize.Path != authorizeURL ||
		query.Get("client_id") != dynamicClientID || query.Get("ext_agent_host_id") != host ||
		query.Get("scope") != requestedScopes || query.Get("code_challenge_method") != "S256" ||
		query.Get("redirect_uri") != callbackURI || query.Get("agent_name_hint") != "Groundplane" {
		t.Fatal("initial authorization did not use the official public-client registration flow")
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signed := signTestIdentity(t, key, query.Get("nonce"), testAccess)
	var exchanges, revocations int
	client := newTestClient(func(response http.ResponseWriter, request *http.Request) {
		switch request.URL.String() {
		case jwksURL:
			writeTestKeys(t, response, key)
		case tokenURL:
			exchanges++
			if request.ParseForm() != nil || request.Form.Get("client_id") != testClientID ||
				request.Form.Get("resource") != resource ||
				request.Method != http.MethodPost ||
				request.Form.Has("client_secret") {
				t.Fatal("invalid public token request")
			}
			switch request.Form.Get("grant_type") {
			case "authorization_code":
				verifier := request.Form.Get("code_verifier")
				challenge := sha256.Sum256([]byte(verifier))
				if base64.RawURLEncoding.EncodeToString(challenge[:]) != query.Get("code_challenge") ||
					request.Form.Get("redirect_uri") != callbackURI || request.Form.Get("code") != "received-code" {
					t.Fatal("code exchange did not match the authorized loopback and PKCE verifier")
				}
				writeTestJSON(t, response, tokenResponse{
					AccessToken: testAccess, RefreshToken: testRefresh, IDToken: signed,
					TokenType: "Bearer", Scope: requestedScopes, ExpiresIn: 3600,
				})
			case "refresh_token":
				if request.Form.Get("refresh_token") != testRefresh || request.Form.Has("scope") {
					t.Fatal("refresh did not preserve the issued client's grant")
				}
				writeTestJSON(t, response, tokenResponse{
					AccessToken: "rotated-access", RefreshToken: testRotation, TokenType: "Bearer", ExpiresIn: 3600,
				})
			default:
				t.Fatal("unexpected OAuth grant")
			}
		case modelsURL:
			if request.Method != http.MethodGet || request.Header.Get("Authorization") != "Bearer rotated-access" {
				t.Fatal("model discovery did not use the rotated plan token")
			}
			_, _ = response.Write(
				[]byte(
					`{"models":[{"slug":"first","display_name":"First","visibility":"list"},{"slug":"internal","visibility":"hidden"},{"slug":"second","display_name":"Second","visibility":"list"}]}`,
				),
			)
		case revokeURL:
			revocations++
			if request.ParseForm() != nil || request.Form.Get("token") != testRotation ||
				request.Form.Get(
					"token_type_hint",
				) != "refresh_token" || request.Form.Get("client_id") != testClientID {
				t.Fatal("revocation did not target the rotated refresh token")
			}
		default:
			t.Fatal("request left the fixed provider endpoints")
		}
	})
	callback := url.Values{"state": {"incorrect"}, "code": {"received-code"}, "client_id": {testClientID}}
	if _, err := client.Complete(ctx, attempt, callback); err == nil || exchanges != 0 {
		t.Fatal("wrong state reached the provider")
	}
	callback.Set("state", query.Get("state"))
	creds, err := client.Complete(ctx, attempt, callback)
	if err != nil || creds.Subject != testSubject || creds.ClientID != testClientID ||
		creds.Email != "ops@example.com" {
		t.Fatalf("valid plan authorization failed: %v", err)
	}
	if _, err := client.Complete(ctx, attempt, callback); err == nil || exchanges != 1 {
		t.Fatal("callback could be replayed")
	}
	if err := client.ValidateTransfer(ctx, creds); err != nil {
		t.Fatalf("valid signed handoff was rejected: %v", err)
	}
	tampered := creds
	tampered.AccessToken = "unrelated-access"
	if err := client.ValidateTransfer(ctx, tampered); err == nil {
		t.Fatal("signed handoff allowed an unrelated access token")
	}
	rotated, err := client.Refresh(ctx, creds)
	if err != nil || rotated.RefreshToken != testRotation || rotated.Subject != creds.Subject ||
		rotated.IDToken != creds.IDToken || !hasPlanScopes(rotated.Scopes) {
		t.Fatalf("refresh did not return the rotated credential set: %v", err)
	}
	models, err := client.Models(ctx, rotated.AccessToken)
	if err != nil || len(models) != 2 || models[0].Slug != "first" || models[1].Slug != "second" {
		t.Fatalf("incorrect visible model catalog: %v, %v", models, err)
	}
	if err := client.Revoke(ctx, rotated); err != nil || revocations != 1 {
		t.Fatalf("revocation failed: %v", err)
	}
	if strings.Contains(fmt.Sprintf("%+v %#v %v", rotated, rotated, attempt), testRotation) {
		t.Fatal("formatting the credential set disclosed its refresh token")
	}
}

func TestIdentityConsentCannotEnableInferenceAndReauthorizationCannotChangeClient(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	host := NewHostID()
	first, address, err := Begin(host, callbackURI, nil)
	if err != nil {
		t.Fatal(err)
	}
	authorize, _ := url.Parse(address)
	query := authorize.Query()
	var exchanges int
	client := newTestClient(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.String() == jwksURL {
			writeTestKeys(t, response, key)
			return
		}
		exchanges++
		writeTestJSON(
			t,
			response,
			tokenResponse{IDToken: signTestIdentity(t, key, query.Get("nonce"), ""), Scope: "openid profile email"},
		)
	})
	callback := url.Values{"state": {query.Get("state")}, "code": {"code"}, "client_id": {testClientID}}
	identity, err := client.Complete(t.Context(), first, callback)
	if err == nil || identity.Subject != testSubject || identity.ClientID != testClientID ||
		identity.AccessToken != "" ||
		identity.IDToken != "" {
		t.Fatal("identity-only consent was not safely separated from inference access")
	}
	next, address, err := Begin(host, callbackURI, &identity)
	if err != nil {
		t.Fatal(err)
	}
	authorize, _ = url.Parse(address)
	query = authorize.Query()
	if query.Get("client_id") != testClientID || query.Has("agent_name_hint") || query.Get("prompt") != "consent" ||
		query.Get("ext_agent_host_id") != host {
		t.Fatal("re-consent lost the original client or host identity")
	}
	callback.Set("state", query.Get("state"))
	callback.Set("client_id", "oaiapp_other")
	if _, err := client.Complete(t.Context(), next, callback); err == nil || exchanges != 1 {
		t.Fatal("reauthorization accepted a different issued client")
	}
}

func TestTokenErrorsExcludeOAuthSecrets(t *testing.T) {
	client := newTestClient(func(response http.ResponseWriter, _ *http.Request) {
		response.WriteHeader(http.StatusBadRequest)
		_, _ = response.Write([]byte(`{"error":"invalid_grant","error_description":"refresh-fixture"}`))
	})
	_, err := client.Refresh(t.Context(), Credentials{
		Issuer: issuer, ClientID: testClientID, Subject: testSubject,
		RefreshToken: testRefresh, Scopes: strings.Fields(requestedScopes),
	})
	if err == nil || strings.Contains(err.Error(), testRefresh) || !strings.Contains(err.Error(), "Sign in again") {
		t.Fatalf("wrong redacted refresh response: %v", err)
	}
}

func TestTokenRejectsNonceMismatchAndForgedSignature(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	client := newTestClient(func(response http.ResponseWriter, request *http.Request) {
		if request.Context().Err() != nil {
			t.Fatal("identity verifier lost request context")
		}
		writeTestKeys(t, response, key)
	})
	raw := signTestIdentity(t, key, "expected", testAccess)
	if _, err := client.verifyIdentity(t.Context(), raw, testClientID, "different", testAccess); err == nil {
		t.Fatal("signed token with a wrong nonce was accepted")
	}
	parts := strings.Split(raw, ".")
	signature, _ := base64.RawURLEncoding.DecodeString(parts[2])
	signature[0] ^= 1
	parts[2] = base64.RawURLEncoding.EncodeToString(signature)
	if _, err := client.verifyIdentity(context.Background(), strings.Join(parts, "."), testClientID, "expected", testAccess); err == nil {
		t.Fatal("token with a forged signature was accepted")
	}
}

func signTestIdentity(t *testing.T, key *rsa.PrivateKey, nonce, access string) string {
	t.Helper()
	claims := identityClaims{
		Issuer: issuer, Subject: testSubject, Audience: json.RawMessage(`["oaiapp_fixture"]`),
		Email: "ops@example.com", EmailVerified: true, Nonce: nonce, IssuedAt: time.Now().Add(-time.Minute).Unix(),
		Expires: time.Now().Add(time.Hour).Unix(),
	}
	if access != "" {
		digest := sha256.Sum256([]byte(access))
		claims.AccessHash = base64.RawURLEncoding.EncodeToString(digest[:sha256.Size/2])
	}
	raw, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	encoding := base64.RawURLEncoding
	signable := encoding.EncodeToString(
		[]byte(`{"alg":"RS256","kid":"signing-fixture"}`),
	) + "." + encoding.EncodeToString(
		raw,
	)
	digest := sha256.Sum256([]byte(signable))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	return signable + "." + encoding.EncodeToString(signature)
}

func writeTestKeys(t *testing.T, response http.ResponseWriter, key *rsa.PrivateKey) {
	t.Helper()
	writeTestJSON(t, response, struct {
		Keys []signingKey `json:"keys"`
	}{Keys: []signingKey{{
		ID: testKeyID, Type: "RSA", Use: "sig", Algorithm: "RS256",
		Modulus:  base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		Exponent: base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
	}}})
}

func writeTestJSON(t *testing.T, response http.ResponseWriter, value any) {
	t.Helper()
	if err := json.NewEncoder(response).Encode(value); err != nil {
		t.Fatal(err)
	}
}
