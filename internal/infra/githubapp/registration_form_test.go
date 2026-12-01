package githubapp

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"
)

func TestRegistrationFormBuildsPrivateGitHubManifest(t *testing.T) {
	for _, tc := range []struct {
		name     string
		account  RegistrationAccount
		org      string
		origin   string
		homepage string
		action   string
		previews bool
	}{
		{
			name: "personal", account: PersonalRegistration, origin: "http://localhost:7443/", homepage: "http://localhost:7443",
			action: "https://github.com/settings/apps/new",
		},
		{
			name: "organization with previews", account: OrganizationRegistration, org: "Example-Org",
			origin: "https://100.70.0.1:7443", homepage: "https://100.70.0.1:7443", previews: true,
			action: "https://github.com/organizations/Example-Org/settings/apps/new",
		},
		{
			name: "private IPv4", account: PersonalRegistration, origin: "http://192.168.20.1:80", homepage: "http://192.168.20.1",
			action: "https://github.com/settings/apps/new",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const appName = "Société Test App"
			form, err := BuildRegistrationForm(RegistrationFormInput{
				AppName: appName, ConsoleOrigin: tc.origin, Account: tc.account, Organization: tc.org, Previews: tc.previews,
			})
			if err != nil || form.ActionURL != tc.action {
				t.Fatalf("Registration did not produce the expected GitHub form destination: %v", err)
			}
			var manifest struct {
				Name        string            `json:"name"`
				Homepage    string            `json:"url"`
				Redirect    string            `json:"redirect_url"`
				Public      *bool             `json:"public"`
				OAuth       *bool             `json:"request_oauth_on_install"`
				Permissions map[string]string `json:"default_permissions"`
				Hook        json.RawMessage   `json:"hook_attributes"`
				Events      json.RawMessage   `json:"default_events"`
				Setup       json.RawMessage   `json:"setup_url"`
				OAuthURLs   json.RawMessage   `json:"callback_urls"`
			}
			if err := json.Unmarshal([]byte(form.ManifestJSON), &manifest); err != nil {
				t.Fatal(err)
			}
			if manifest.Name != appName || manifest.Homepage != tc.homepage ||
				manifest.Redirect != tc.homepage+"/github/app-registration/return" {
				t.Fatal("Manifest lost the reviewed App name or the exact private return origin")
			}
			if manifest.Public == nil || *manifest.Public || manifest.OAuth == nil || *manifest.OAuth ||
				manifest.Hook != nil || manifest.Events != nil || manifest.Setup != nil || manifest.OAuthURLs != nil {
				t.Fatal("Polling-only registration enabled a public App, delegated OAuth, or external callbacks")
			}
			expectedPermissions := map[string]string{
				"actions": "write", "contents": "read", "administration": "read", "metadata": "read",
			}
			if tc.previews {
				expectedPermissions["pull_requests"] = "read"
			}
			if !maps.Equal(manifest.Permissions, expectedPermissions) {
				t.Fatalf("Unexpected GitHub permissions: %v", manifest.Permissions)
			}
		})
	}
}

func TestRegistrationFormRejectsUntrustedDestinations(t *testing.T) {
	for _, raw := range []string{
		"//localhost", "javascript:localhost", "https://203.0.113.9", "https://outside.example",
		"https://node.tailnet.ts.net", "http://0.0.0.0", "http://[::1]", "http://100.63.255.255",
		"http://127.0.0.1:0", "http://localhost:99999", "http://localhost:", "http://guest@localhost",
		"http://localhost/elsewhere", "http://localhost/%2F", "http://localhost/?", "http://localhost/#",
		"http://localhost?next=https://outside.example", "http://localhost\\@outside.example",
	} {
		t.Run(raw, func(t *testing.T) {
			form, err := BuildRegistrationForm(RegistrationFormInput{
				AppName: "Test GP", ConsoleOrigin: raw, Account: PersonalRegistration,
			})
			if err == nil || form != (RegistrationForm{}) {
				t.Fatal("Untrusted origin produced a registration form")
			}
		})
	}
	for _, owner := range []string{"", "../org", "one/two", "org?next=", "org%2fadmin", "-org", "org-", "a--b", strings.Repeat("a", 40)} {
		form, err := BuildRegistrationForm(RegistrationFormInput{
			AppName: "Test GP", ConsoleOrigin: "http://localhost", Account: OrganizationRegistration, Organization: owner,
		})
		if err == nil || form != (RegistrationForm{}) {
			t.Fatal("Untrusted organization produced a registration form")
		}
	}
	form, err := BuildRegistrationForm(RegistrationFormInput{
		AppName: "Test GP", ConsoleOrigin: "http://localhost", Account: PersonalRegistration, Organization: "example-org",
	})
	if err == nil || form != (RegistrationForm{}) {
		t.Fatal("Personal registration accepted conflicting organization input")
	}
}
