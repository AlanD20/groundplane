package githubapp

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestManifestConversionUsesCodeOnlyAndReturnsRedactedCredentials(t *testing.T) {
	const code = "sample-one-use-code"
	app := manifestTestApp()
	key := pem.EncodeToMemory(
		&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(manifestTestKey(t))},
	)
	body, err := json.Marshal(struct {
		AppIdentity
		PrivateKeyPEM string `json:"pem"`
		WebhookSecret string `json:"webhook_secret"`
		ClientSecret  string `json:"client_secret"`
	}{app, string(key), "test-webhook-secret", "unused-test-client-secret"})
	if err != nil {
		t.Fatal(err)
	}
	client := &Client{http: newHTTPClient()}
	client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodPost || request.URL.String() != apiBase+"/app-manifests/"+code+"/conversions" ||
			request.Header.Get("Authorization") != "" || request.Header.Get("X-GitHub-Api-Version") != apiVersion ||
			request.Body != http.NoBody {
			t.Fatal("Registration must use only the code at the fixed GitHub endpoint")
		}
		return &http.Response{StatusCode: http.StatusCreated, Body: io.NopCloser(bytes.NewReader(body))}, nil
	})

	identity, credentials, err := client.convertManifest(t.Context(), code)
	if err != nil || identity != app || !bytes.Equal(credentials.PrivateKeyPEM, key) ||
		string(credentials.WebhookSecret) != "test-webhook-secret" {
		t.Fatal("Manifest exchange did not return the created App and its credentials")
	}
	serialized, err := json.Marshal(credentials)
	if err != nil || string(serialized) != "{}" ||
		fmt.Sprintf("%v %#v", credentials, &credentials) != credentials.String()+" "+credentials.GoString() {
		t.Fatal("Secret credentials must stay out of default formatting and JSON")
	}
	pemBytes, webhookBytes := credentials.PrivateKeyPEM, credentials.WebhookSecret
	credentials.Clear()
	if credentials.PrivateKeyPEM != nil || credentials.WebhookSecret != nil ||
		len(bytes.Trim(pemBytes, "\x00")) != 0 || len(bytes.Trim(webhookBytes, "\x00")) != 0 {
		t.Fatal("Clearing credentials must clear the returned credential buffers")
	}
}

func TestManifestConversionDoesNotReplayOrExposeRequestData(t *testing.T) {
	const code = "sample-sensitive-code"
	cases := []struct {
		name     string
		code     string
		status   int
		body     string
		attempts int
	}{
		{name: "nested path", code: "../unexpected", attempts: 0},
		{name: "redirect", code: code, status: http.StatusTemporaryRedirect, attempts: 1},
		{name: "request failure", code: code, attempts: 1},
		{name: "invalid private key", code: code, status: http.StatusCreated, attempts: 1,
			body: `{"id":23,"slug":"test-app","owner":{"id":42,"login":"example-org","type":"Organization"},"pem":"sensitive-response"}`},
		{name: "oversized", code: code, status: http.StatusCreated, attempts: 1,
			body: strings.Repeat("x", maxManifestResponseBytes+1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &Client{http: newHTTPClient()}
			requests := 0
			client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				requests++
				if tc.status == 0 {
					return nil, errors.New(request.URL.String())
				}
				return &http.Response{
					StatusCode: tc.status,
					Header:     http.Header{"Location": {"https://untrusted.example/" + code}},
					Body:       io.NopCloser(strings.NewReader(tc.body)),
				}, nil
			})
			identity, credentials, err := client.convertManifest(t.Context(), tc.code)
			if err == nil || identity != (AppIdentity{}) || credentials.PrivateKeyPEM != nil ||
				credentials.WebhookSecret != nil ||
				strings.Contains(err.Error(), code) ||
				strings.Contains(err.Error(), "sensitive-response") ||
				requests != tc.attempts {
				t.Fatal("Registration failure must stop without replay or leaking request data")
			}
		})
	}
}

func TestAppInstallationInventoryVerifiesAppJWTAndExactIdentity(t *testing.T) {
	app := manifestTestApp()
	key := manifestTestKey(t)
	client := &Client{appID: id(app.ID), key: key, http: newHTTPClient()}
	const (
		list = "/app/installations?per_page=1&page=1"
		get  = "/app/installations/17"
	)
	record := appInstallationRecord{
		ID: 17, AppID: app.ID, AppSlug: app.Slug, Account: app.Owner, TargetID: app.Owner.ID,
		TargetType: app.Owner.Type, RepositorySelection: "selected", Permissions: registrationPermissions(false),
	}
	listRecord := record
	var paths []string
	client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.URL.Scheme != "https" || request.URL.Host != "api.github.com" || request.Method != http.MethodGet {
			t.Fatal("App installation inventory used an unexpected provider endpoint")
		}
		verifyManifestTestJWT(t, request.Header.Get("Authorization"), key, app)
		path := request.URL.RequestURI()
		paths = append(paths, path)
		var body []byte
		var err error
		switch path {
		case list:
			body, err = json.Marshal([]appInstallationRecord{listRecord})
		case get:
			body, err = json.Marshal(record)
		default:
			t.Fatal("Inventory must use only the two App installation endpoints")
		}
		if err != nil {
			t.Fatal(err)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, nil
	})

	installations, more, err := client.AppInstallations(t.Context(), app, 1, 1)
	if err != nil || !more || len(installations) != 1 || installations[0].Account != app.Owner ||
		installations[0].RepositorySelection != "selected" {
		t.Fatal("Expected authenticated installation page and exact owning account")
	}
	selected, err := client.AppInstallation(t.Context(), app, 17)
	if err != nil || selected.ID != installations[0].ID || selected.Account != app.Owner ||
		selected.RegistrationEligibility(app, false) != "eligible" || paths[0] != list || paths[1] != get {
		t.Fatal("Expected fresh evidence for the exact selected installation")
	}
	record.Permissions["contents"] = "write"
	selected, err = client.AppInstallation(t.Context(), app, 17)
	if err != nil || selected.RegistrationEligibility(app, false) != "permissions_changed" {
		t.Fatal("Installation accepted a permission that differs from the approved manifest")
	}
	listRecord.AppSlug = "different-app"
	if _, _, err := client.AppInstallations(t.Context(), app, 1, 1); err == nil {
		t.Fatal("Inventory accepted a different GitHub App")
	}
	record.ID = 18
	if _, err := client.AppInstallation(t.Context(), app, 17); err == nil {
		t.Fatal("Selection accepted a different GitHub installation")
	}
}

func manifestTestApp() AppIdentity {
	return AppIdentity{ID: 23, Slug: "test-app", Owner: AppAccount{ID: 42, Login: "example-org", Type: "Organization"}}
}

func manifestTestKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func verifyManifestTestJWT(t *testing.T, authorization string, key *rsa.PrivateKey, app AppIdentity) {
	t.Helper()
	credential, ok := strings.CutPrefix(authorization, "Bearer ")
	parts := strings.Split(credential, ".")
	if !ok || len(parts) != 3 {
		t.Fatal("Expected a signed App JWT in the Authorization header")
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || rsa.VerifyPKCS1v15(&key.PublicKey, crypto.SHA256, digest[:], signature) != nil {
		t.Fatal("Installation request JWT was signed by a different key")
	}
	claims, err := base64.RawURLEncoding.DecodeString(parts[1])
	var payload struct {
		Issuer string `json:"iss"`
	}
	if err != nil || json.Unmarshal(claims, &payload) != nil || payload.Issuer != id(app.ID) {
		t.Fatal("Installation request JWT identifies the wrong App")
	}
}
