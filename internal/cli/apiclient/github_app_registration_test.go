package apiclient

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"testing"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

func TestBeginGitHubAppRegistrationChecksBrowserHandoff(t *testing.T) {
	input := apiTypes.GitHubAppRegistrationBeginRequest{
		Scope: apiTypes.GitHubConnectionScope{Kind: "environment", ID: "env_01H00000000000000000000000"},
		Name:  "Preview delivery", Account: "organization", Organization: "test-owner", Previews: true,
	}
	const registrationID = "ghr_01H00000000000000000000000"
	const key = "github-app-registration-begin"
	query := url.Values{"id": {registrationID}, "scope_kind": {input.Scope.Kind}, "scope_id": {input.Scope.ID}}
	token := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))
	safeLink := "https://100.75.100.4/github/app-registration/launch?" + query.Encode() + "#" + token
	query.Set("scope_id", "env_01H00000000000000000000001")
	wrongScopeLink := "https://100.75.100.4/github/app-registration/launch?" + query.Encode() + "#" + token
	for _, test := range []struct {
		name string
		link string
		ok   bool
	}{
		{name: "exact private launch", link: safeLink, ok: true},
		{name: "redeemed replay", ok: true},
		{name: "unexpected public origin", link: "https://example.com" + safeLink[len("https://100.75.100.4"):]},
		{name: "wrong scope", link: wrongScopeLink},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := New("http://localhost:1234")
			client.HTTP.Transport = githubRegistrationTestTransport(
				func(request *http.Request) (*http.Response, error) {
					if request.Method != http.MethodPost || request.URL.Path != githubAppRegistrationsPath {
						t.Fatalf("unexpected request %s %s", request.Method, request.URL.Path)
					}
					if request.Header.Get("Idempotency-Key") != key || request.Header.Get("Origin") != "" {
						t.Fatal("CLI begin must reuse the selected key and use the private CLI authority")
					}
					var submitted apiTypes.GitHubAppRegistrationBeginRequest
					if err := json.NewDecoder(request.Body).Decode(&submitted); err != nil || submitted != input {
						t.Fatalf("submitted intent = %+v, %v", submitted, err)
					}
					body, err := json.Marshal(apiTypes.GitHubAppRegistrationLaunch{
						Registration: apiTypes.GitHubAppRegistration{
							ID:    registrationID,
							Scope: input.Scope,
							Phase: "awaiting_github",
						},
						BrowserURL: test.link,
					})
					if err != nil {
						t.Fatal(err)
					}
					return &http.Response{
						StatusCode: http.StatusCreated, Header: http.Header{"Content-Type": {"application/json"}},
						Body: io.NopCloser(bytes.NewReader(body)),
					}, nil
				},
			)
			result, err := client.BeginGitHubAppRegistration(t.Context(), input, key)
			if test.ok {
				if err != nil || result.Registration.ID != registrationID || result.BrowserURL != test.link {
					t.Fatalf("expected exact registration and launch handoff, error = %v", err)
				}
			} else if err == nil || result.BrowserURL != "" {
				t.Fatal("unsafe launch was returned to the operator")
			}
		})
	}
}

type githubRegistrationTestTransport func(*http.Request) (*http.Response, error)

func (transport githubRegistrationTestTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}
