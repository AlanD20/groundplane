package gitdeliveryoperator

import (
	"crypto/sha256"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	api "github.com/AlanD20/groundplane/pkg/api"
)

func (operator *RegistrationOperator) BrowserLaunch(w http.ResponseWriter, request *http.Request) {
	setRegistrationReturnHeaders(w.Header())
	origin := operator.originByHost[request.Host]
	if origin == "" || request.URL.EscapedPath() != RegistrationLaunchPath {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	identity, ok := registrationLaunchIdentity(request.URL)
	if !ok {
		http.Error(w, "This GitHub App setup link is invalid.", http.StatusBadRequest)
		return
	}
	if request.Method == http.MethodGet {
		current, err := operator.delivery.connections.GetRegistration(request.Context(), identity)
		available := false
		if err == nil && current.Record.Launch != nil && time.Now().Before(current.Record.ExpiresAt) {
			_, available = reviewedRegistrationForm(current.Record, origin)
		}
		wipeRegistration(current.Record)
		if !available {
			http.Error(w, "This GitHub App setup link is invalid or expired.", http.StatusNotFound)
			return
		}
		nonce, err := newRegistrationToken()
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().
			Set("Content-Security-Policy", "default-src 'none'; script-src 'nonce-"+nonce+"'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		// A no-referrer form navigation serializes the Origin header as null.
		// Keep the referrer on the same origin for the protected local POST.
		w.Header().Set("Referrer-Policy", "same-origin")
		writeRegistrationPage(w, launchPage, struct {
			registrationPageContext
			Action, Nonce string
		}{
			registrationPageContext: registrationPageContext{
				Title: "Create GitHub App", Back: operator.registrationBackURL(request.Context(), identity),
			},
			Action: RegistrationLaunchPath + "?" + request.URL.Query().Encode(), Nonce: nonce,
		})
		return
	}
	browserOrigin := request.Header.Get("Origin")
	if request.Method != http.MethodPost || browserOrigin == "" ||
		!operator.AllowsBrowserRequest(browserOrigin, request.Host, request.Header.Get("Sec-Fetch-Site")) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	request.Body = http.MaxBytesReader(w, request.Body, 1024)
	if err != nil || mediaType != "application/x-www-form-urlencoded" || request.ParseForm() != nil {
		http.Error(w, "This GitHub App setup link is invalid.", http.StatusBadRequest)
		return
	}
	token, theme := request.PostForm.Get("token"), request.PostForm.Get("theme")
	themes := request.PostForm["theme"]
	if len(request.PostForm["token"]) != 1 || !validRegistrationChallenge(token) ||
		(len(request.PostForm) != 1 && (len(request.PostForm) != 2 || len(themes) != 1 || (theme != "light" && theme != "dark"))) {
		http.Error(w, "This GitHub App setup link is invalid.", http.StatusBadRequest)
		return
	}
	operator.openLaunch(w, request, identity, origin, theme, sha256.Sum256([]byte(token)))
}

func registrationLaunchIdentity(endpoint *url.URL) (githubconnection.RegistrationIdentity, bool) {
	if len(endpoint.RawQuery) > 512 {
		return githubconnection.RegistrationIdentity{}, false
	}
	values, err := url.ParseQuery(endpoint.RawQuery)
	if err != nil || len(values) != 3 || len(values["id"]) != 1 || len(values["scope_kind"]) != 1 ||
		len(values["scope_id"]) != 1 {
		return githubconnection.RegistrationIdentity{}, false
	}
	identity := githubconnection.RegistrationIdentity{
		ID: values.Get("id"),
		Scope: connectionScope(api.GitHubConnectionScope{
			Kind: values.Get("scope_kind"), ID: values.Get("scope_id"),
		}),
	}
	return identity, identity.Scope.Kind != "" && ids.Validate(identity.Scope.Kind, identity.Scope.ID) == nil &&
		ids.Validate(githubconnection.RegistrationIDKind, identity.ID) == nil
}

func (operator *RegistrationOperator) openLaunch(
	w http.ResponseWriter,
	request *http.Request,
	identity githubconnection.RegistrationIdentity,
	origin, theme string,
	digest [sha256.Size]byte,
) {
	ctx := request.Context()
	connections := operator.delivery.connections
	current, err := connections.GetRegistration(ctx, identity)
	if err != nil {
		http.Error(w, "This GitHub App setup link is invalid or expired.", http.StatusNotFound)
		return
	}
	record := current.Record
	defer wipeRegistration(record)
	form, matches := reviewedRegistrationForm(record, origin)
	if !matches {
		http.Error(w, "This GitHub App setup link is invalid or expired.", http.StatusNotFound)
		return
	}
	challenge, err := newRegistrationBrowserChallenge()
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	next, err := connections.RedeemRegistrationLaunch(
		ctx,
		identity,
		current.Revision,
		digest,
		githubconnection.RegistrationProof{
			State: sha256.Sum256([]byte(challenge.state)), Browser: registrationBrowserProof(origin, challenge.browser),
		},
		time.Now().UTC(),
	)
	if err != nil {
		http.Error(w, "This GitHub App setup link is invalid, expired or already open.", http.StatusConflict)
		return
	}
	defer wipeRegistration(next.Record)
	http.SetCookie(w, challenge.cookie(strings.HasPrefix(origin, "https://"), record.ExpiresAt))
	w.Header().
		Set("Content-Security-Policy", "default-src 'none'; form-action https://github.com 'self'; frame-ancestors 'none'; base-uri 'none'")
	writeRegistrationPage(w, approvalPage, struct {
		registrationPageContext
		Name, Action, Manifest string
		Previews               bool
	}{
		registrationPageContext: registrationPageContext{
			Title: "Approve GitHub App creation", Theme: theme, Back: operator.registrationBackURL(ctx, identity),
		},
		Name: record.Name, Action: challenge.formAction(form), Manifest: form.ManifestJSON, Previews: record.Previews,
	})
}

// The reviewed manifest commits to the origin in both the App and callback URLs.
func reviewedRegistrationForm(record githubconnection.Registration, origin string) (githubapp.RegistrationForm, bool) {
	account := githubapp.PersonalRegistration
	if record.Account.Kind == githubconnection.GitHubOrganization {
		account = githubapp.OrganizationRegistration
	}
	form, err := githubapp.BuildRegistrationForm(githubapp.RegistrationFormInput{
		AppName: record.Name, ConsoleOrigin: origin, Account: account, Organization: record.Account.Organization, Previews: record.Previews,
	})
	return form, err == nil && sha256.Sum256([]byte(form.ManifestJSON)) == record.ManifestDigest
}
