package app

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/app/gitdeliveryplatform"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/gitdeliveryoperator"
	"github.com/AlanD20/groundplane/internal/controller/gitreleasebridge"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestGitHubAppRegistrationPrivateBrowserHandoff(t *testing.T) {
	t.Run("private HTTP", func(t *testing.T) {
		testGitHubAppRegistrationPrivateBrowserHandoff(t, "http://127.0.0.1:9876", "http://127.0.0.1:9876")
	})
	t.Run("private HTTPS frontend", func(t *testing.T) {
		testGitHubAppRegistrationPrivateBrowserHandoff(t, "https://127.0.0.1:443", "https://127.0.0.1")
	})
}

func testGitHubAppRegistrationPrivateBrowserHandoff(t *testing.T, configuredOrigin, browserOrigin string) {
	t.Helper()
	const alternate = "http://127.0.0.3:9877"
	const primaryKey = "qa-registration-private-begin"
	// The transport to the Controller is HTTP, with the original Host. The
	// value of Origin is the browser's canonical view of the frontend.
	backendOrigin := "http://" + strings.TrimPrefix(strings.TrimPrefix(browserOrigin, "https://"), "http://")
	fixture := newNativeVolumeFixture(t)
	key, err := ageinfra.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	cipher := nativeVolumeCipher{key: key}
	protector, err := secretvalue.NewProtector(cipher, cipher)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := requestidempotency.NewCoordinator(protector)
	if err != nil {
		t.Fatal(err)
	}
	replays, err := etcd.NewIdempotencyRepository(fixture.store)
	if err != nil {
		t.Fatal(err)
	}
	delivery, err := gitdeliveryplatform.New(fixture.store, cipher, coordinator, replays,
		gitreleasebridge.New(nil, nil, fixture.queue, nil, fixture.store))
	if err != nil {
		t.Fatal(err)
	}
	registration, err := gitdeliveryoperator.NewRegistrationOperator(delivery, cipher, configuredOrigin, alternate)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler := handlers.New(nil, logger, handlers.Options{GitHubAppRegistration: registration}).HTTPHandler()
	requestBody, err := json.Marshal(api.GitHubAppRegistrationBeginRequest{
		Scope: api.GitHubConnectionScope{Kind: "environment", ID: fixture.environmentID},
		Name:  "Registration test", Account: "personal",
	})
	if err != nil {
		t.Fatal(err)
	}
	beginRequestAt := func(requestHost, requestOrigin, fetchSite, requested, key string) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest(
			http.MethodPost,
			backendOrigin+"/api/v1/github-app-registrations",
			strings.NewReader(string(requestBody)),
		)
		if requestHost != "" {
			request.Host = requestHost
			request.Header.Set("X-Forwarded-Host", strings.TrimPrefix(backendOrigin, "http://"))
			request.Header.Set("X-Forwarded-Proto", "https")
		}
		if requestOrigin != "" {
			request.Header.Set("Origin", requestOrigin)
		}
		if fetchSite != "" {
			request.Header.Set("Sec-Fetch-Site", fetchSite)
		}
		if requested != "" {
			request.Header.Set("X-GP-Console-Origin", requested)
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Idempotency-Key", key)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	beginRequest := func(requestHost, requestOrigin, fetchSite string) *httptest.ResponseRecorder {
		return beginRequestAt(requestHost, requestOrigin, fetchSite, "", primaryKey)
	}
	for _, invalid := range []struct{ name, host, origin, fetchSite string }{
		{name: "wrong Host even with forwarded headers", host: "127.0.0.2", origin: browserOrigin, fetchSite: "same-origin"},
		{name: "wrong Origin", origin: "https://127.0.0.2", fetchSite: "same-origin"},
		{name: "cross-site metadata", origin: browserOrigin, fetchSite: "cross-site"},
		{name: "cross-site metadata without Origin", fetchSite: "cross-site"},
	} {
		response := beginRequest(invalid.host, invalid.origin, invalid.fetchSite)
		if response.Code != http.StatusForbidden {
			t.Fatalf("%s returned %d, want forbidden", invalid.name, response.Code)
		}
		expected := ""
		if invalid.fetchSite == "same-origin" {
			expected = browserOrigin + "," + alternate
		}
		if got := response.Header().Get("X-GP-Console-Origins"); got != expected {
			t.Fatalf("%s returned Console origin %q, want %q", invalid.name, got, expected)
		}
	}
	for _, selection := range []string{"http://127.0.0.9:8080", "https://github.com"} {
		response := beginRequestAt("", browserOrigin, "same-origin", selection, primaryKey)
		if response.Code != http.StatusForbidden ||
			response.Header().Get("X-GP-Console-Origins") != browserOrigin+","+alternate {
			t.Fatalf("unapproved callback %q was not rejected: %d", selection, response.Code)
		}
	}
	begin := func(requestOrigin, fetchSite string) api.GitHubAppRegistrationLaunch {
		t.Helper()
		response := beginRequest("", requestOrigin, fetchSite)
		var result api.GitHubAppRegistrationLaunch
		if response.Code != http.StatusCreated || response.Header().Get("Cache-Control") != "no-store" ||
			json.Unmarshal(response.Body.Bytes(), &result) != nil {
			t.Fatalf("registration did not return a protected acceptance (status %d)", response.Code)
		}
		return result
	}
	accepted := begin(browserOrigin, "same-origin")
	if replay := begin("", ""); accepted.BrowserURL == "" || replay != accepted {
		t.Fatal("native CLI Begin replay did not restore the same private approval link")
	}
	alternateHost := strings.TrimPrefix(alternate, "http://")
	otherKey := "qa-registration-alternate-begin"
	other := beginRequestAt("", browserOrigin, "same-origin", alternate, otherKey)
	var alternateLaunch api.GitHubAppRegistrationLaunch
	if other.Code != http.StatusCreated || json.Unmarshal(other.Body.Bytes(), &alternateLaunch) != nil ||
		!strings.HasPrefix(alternateLaunch.BrowserURL, alternate+"/") {
		t.Fatal("choosing an alternate Console did not return a launch bound to that address")
	}
	reused := beginRequestAt(alternateHost, alternate, "same-origin", alternate, primaryKey)
	if reused.Code != http.StatusBadRequest || !strings.Contains(reused.Body.String(), "idempotency.mismatch") {
		t.Fatalf("cross-origin registration replay returned %d, want idempotency mismatch", reused.Code)
	}
	launch, err := url.Parse(accepted.BrowserURL)
	if err != nil || !strings.HasPrefix(accepted.BrowserURL, browserOrigin+"/") ||
		launch.Fragment == "" || launch.Path != "/github/app-registration/launch" {
		t.Fatal("accepted registration did not return a private browser approval link")
	}
	token := launch.Fragment
	launch.Fragment = ""
	launch.Scheme = "http"
	wrongLaunch := httptest.NewRecorder()
	handler.ServeHTTP(wrongLaunch, httptest.NewRequest(http.MethodGet, alternate+launch.RequestURI(), nil))
	if wrongLaunch.Code != http.StatusNotFound {
		t.Fatal("an approved alternate Console could open the primary Console’s browser launch")
	}
	get := httptest.NewRecorder()
	handler.ServeHTTP(get, httptest.NewRequest(http.MethodGet, launch.String(), nil))
	const backLink = `href="/t/volume-check/volume-check/qa?view=integrations"`
	if get.Code != http.StatusOK || get.Header().Get("Referrer-Policy") != "same-origin" ||
		strings.Contains(get.Body.String(), token) || !strings.Contains(get.Body.String(), backLink) {
		t.Fatal("private browser handoff leaked its fragment or lost its same-origin policy")
	}
	theme := "light"
	if strings.HasPrefix(browserOrigin, "https://") {
		theme = "dark"
	}
	post := func(requestOrigin, fetchSite string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(
			http.MethodPost,
			launch.String(),
			strings.NewReader(url.Values{"token": {token}, "theme": {theme}}.Encode()),
		)
		request.Header.Set("Origin", requestOrigin)
		request.Header.Set("Sec-Fetch-Site", fetchSite)
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	if rejected := post("https://outside.example", "same-origin"); rejected.Code != http.StatusForbidden {
		t.Fatal("a foreign browser origin redeemed the link")
	}
	if rejected := post(browserOrigin, "cross-site"); rejected.Code != http.StatusForbidden {
		t.Fatal("a cross-site request redeemed the browser launch")
	}
	approved := post(browserOrigin, "same-origin")
	cookies := approved.Result().Cookies()
	if approved.Code != http.StatusOK || len(cookies) != 1 || !cookies[0].HttpOnly ||
		cookies[0].SameSite != http.SameSiteLaxMode || cookies[0].Secure != strings.HasPrefix(browserOrigin, "https://") ||
		!strings.Contains(approved.Body.String(), "https://github.com/settings/apps/new?state=") ||
		!strings.Contains(approved.Body.String(), `data-theme="`+theme+`"`) ||
		!strings.Contains(approved.Body.String(), backLink) {
		t.Fatalf("registration did not produce a browser-bound GitHub form (status %d)", approved.Code)
	}
	if repeated := post(browserOrigin, "same-origin"); repeated.Code != http.StatusConflict {
		t.Fatal("redeemed browser link was accepted twice")
	}
	if replay := begin("", ""); replay.Registration.ID != accepted.Registration.ID || replay.BrowserURL != "" {
		t.Fatal("Begin replay resurrected a one-time link or changed the registration")
	}
	const callback = "/github/app-registration/return"
	invalid := httptest.NewRecorder()
	handler.ServeHTTP(
		invalid,
		httptest.NewRequest(http.MethodGet, backendOrigin+callback+"?state=invalid&code=example", nil),
	)
	if invalid.Code != http.StatusSeeOther || invalid.Header().Get("Location") != callback ||
		invalid.Header().Get("Referrer-Policy") != "no-referrer" {
		t.Fatal("invalid provider return did not clear callback parameters")
	}

	// Simulate a lost redirect after the provider exchange was durably staged.
	// The returning browser must resume the original scope without reusing its
	// code or relying on state in the old Controller process.
	state := regexp.MustCompile(`\?state=([A-Za-z0-9_-]+)`).FindStringSubmatch(approved.Body.String())
	if len(state) != 2 {
		t.Fatal("approval form did not carry a callback state")
	}
	repository, err := githubconnection.NewRepository(fixture.store, cipher)
	if err != nil {
		t.Fatal(err)
	}
	identity := githubconnection.RegistrationIdentity{
		ID: accepted.Registration.ID, Scope: githubconnection.Scope{Kind: ids.KindEnvironment, ID: fixture.environmentID},
	}
	current, err := repository.GetRegistration(t.Context(), identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt := ids.New(ids.KindOperation)
	proof := githubconnection.RegistrationProof{
		State:   sha256.Sum256([]byte(state[1])),
		Browser: sha256.Sum256([]byte(browserOrigin + "\x00" + cookies[0].Value)),
	}
	claimed, err := repository.ClaimRegistrationExchange(
		t.Context(),
		current.Revision,
		githubconnection.RegistrationCallback{
			Identity: identity, Proof: proof, ManifestDigest: current.Record.ManifestDigest, AttemptID: attempt, At: time.Now().UTC(),
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = repository.StageRegistrationApp(t.Context(), identity, claimed.Revision,
		githubconnection.ProtectedRegistrationCredentials{
			Binding: githubconnection.RegistrationCredentialBinding{
				Registration: identity, AttemptID: attempt,
				App: githubconnection.RegisteredApp{ID: 123, Slug: "registration-test",
					Owner: githubconnection.RegistrationGitHubAccount{
						ID:    456,
						Kind:  githubconnection.GitHubUser,
						Login: "operator",
					}},
			},
			Ciphertext: []byte("fixture key envelope"),
		}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := gitdeliveryoperator.NewRegistrationOperator(delivery, cipher, configuredOrigin, alternate)
	if err != nil {
		t.Fatal(err)
	}
	restartedHandler := handlers.New(nil, logger, handlers.Options{GitHubAppRegistration: restarted}).HTTPHandler()
	originalTransport := http.DefaultTransport
	http.DefaultTransport = rejectRegistrationExchange{t}
	t.Cleanup(func() { http.DefaultTransport = originalTransport })

	replayReturn := func(transportOrigin string, browserCookie *http.Cookie) *httptest.ResponseRecorder {
		query := url.Values{"state": {state[1]}, "code": {"fixture-spent-code"}}
		request := httptest.NewRequest(http.MethodGet, transportOrigin+callback+"?"+query.Encode(), nil)
		request.Header.Set("Sec-Fetch-Site", "cross-site")
		request.AddCookie(browserCookie)
		response := httptest.NewRecorder()
		restartedHandler.ServeHTTP(response, request)
		return response
	}
	wrongCookie := *cookies[0]
	wrongCookie.Value = strings.Repeat("A", 43)
	if foreign := replayReturn(backendOrigin, &wrongCookie); foreign.Header().Get("Location") != callback {
		t.Fatal("incorrect browser proof exposed the registration continuation")
	}
	if foreign := replayReturn(alternate, cookies[0]); foreign.Header().Get("Location") != callback {
		t.Fatal("another approved Console exposed the registration continuation")
	}
	resumed := replayReturn(backendOrigin, cookies[0])
	destination, err := url.Parse(resumed.Header().Get("Location"))
	if err != nil || resumed.Code != http.StatusSeeOther || destination.Path != "/t/volume-check/volume-check/qa" ||
		destination.Query().
			Get("githubRegistration") !=
			identity.ID || destination.Query().Get("view") != "integrations" ||
		len(destination.Query()) != 2 || resumed.Header().Get("Set-Cookie") != "" {
		t.Fatalf("spent callback did not return to scoped setup: %d %v", resumed.Code, err)
	}
}

type rejectRegistrationExchange struct{ t *testing.T }

func (transport rejectRegistrationExchange) RoundTrip(*http.Request) (*http.Response, error) {
	transport.t.Error("a callback replay requested a second GitHub exchange")
	return nil, errors.New("provider exchange prohibited in this test")
}
