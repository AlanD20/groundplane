package gitdeliveryoperator

import (
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/githubapp"
)

func TestRegistrationBrowserReturnRequiresItsOwnChallenge(t *testing.T) {
	first, err := newRegistrationBrowserChallenge()
	if err != nil {
		t.Fatal(err)
	}
	second, err := newRegistrationBrowserChallenge()
	if err != nil {
		t.Fatal(err)
	}
	form := githubapp.RegistrationForm{ActionURL: "https://github.com/settings/apps/new"}
	action, err := url.Parse(first.formAction(form))
	if err != nil || action.Host != "github.com" || action.Query().Get("state") != first.state {
		t.Fatal("GitHub form did not carry the issued challenge")
	}
	const code = "example-GitHub-conversion-code"
	const origin = "https://100.64.0.1"
	base := origin + githubapp.RegistrationCallbackPath
	query := "?state=" + first.state + "&code=" + code
	deadline := time.Now().Add(time.Minute).UTC().Truncate(time.Second)
	request := httptest.NewRequest(http.MethodGet, base+query, nil)
	request.AddCookie(first.cookie(true, deadline))
	request.AddCookie(second.cookie(true, deadline))
	proof, err := readRegistrationBrowserReturn(request, origin)
	if err != nil || proof.code != code || proof.stateHash != sha256.Sum256([]byte(first.state)) ||
		proof.browserHash != sha256.Sum256([]byte(origin+"\x00"+first.browser)) {
		t.Fatal("The return did not match the exact state and browser challenge")
	}
	other, err := readRegistrationBrowserReturn(request, origin+":8443")
	if err != nil || other.stateHash != proof.stateHash || other.browserHash == proof.browserHash {
		t.Fatal("The same browser cookie must prove a different binding on a different origin")
	}
	for _, input := range []struct {
		name   string
		query  string
		cookie *http.Cookie
	}{
		{name: "wrong flow cookie", query: query, cookie: second.cookie(true, deadline)},
		{name: "duplicate state", query: query + "&state=" + second.state, cookie: first.cookie(true, deadline)},
		{name: "duplicate code", query: query + "&code=another", cookie: first.cookie(true, deadline)},
		{name: "unexpected query", query: query + "&next=https://outside.example", cookie: first.cookie(true, deadline)},
	} {
		t.Run(input.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, base+input.query, nil)
			request.AddCookie(input.cookie)
			if _, err := readRegistrationBrowserReturn(request, origin); err == nil {
				t.Fatal("Ambiguous or foreign return reached the GitHub exchange boundary")
			}
		})
	}
}
