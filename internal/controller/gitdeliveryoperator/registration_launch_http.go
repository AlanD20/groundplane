package gitdeliveryoperator

import (
	"bytes"
	"crypto/sha256"
	"html/template"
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

var launchPage = template.Must(template.New("githubRegistration").Parse(`<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Create GitHub App</title><main><h1>Create GitHub App</h1>
<p>Continue to review the App settings before opening GitHub.</p>
<form method="post" action="{{.Action}}"><input id="token" name="token" type="hidden">
<button id="continue" disabled>Continue</button></form>
<noscript>Enable JavaScript to open this one-time setup link.</noscript>
<script nonce="{{.Nonce}}">
const token = location.hash.slice(1);
history.replaceState(null, "", location.pathname + location.search);
if (/^[A-Za-z0-9_-]{43}$/.test(token)) {
  document.getElementById("token").value = token;
  document.getElementById("continue").disabled = false;
}
</script></main></html>`))

var approvalPage = template.Must(template.New("githubRegistrationReview").Parse(`<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Approve GitHub App creation</title><main><h1>Approve GitHub App creation</h1>
<p>Register <strong>{{.Name}}</strong> as a private GitHub App. After approval, return to Groundplane and select an installation with access limited to specific repositories.</p>
<ul><li>Actions write to start and track deployment workflows</li><li>Contents read to fetch source</li>
<li>Administration read to find repository runners</li><li>Metadata read to identify repositories</li>
{{if .Previews}}<li>Pull requests read for previews</li>{{end}}</ul>
<form method="post" action="{{.Action}}"><input name="manifest" type="hidden" value="{{.Manifest}}">
<button>Continue to GitHub</button></form></main></html>`))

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
		writeRegistrationPage(w, launchPage, struct{ Action, Nonce string }{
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
	if err != nil || mediaType != "application/x-www-form-urlencoded" || request.ParseForm() != nil ||
		len(
			request.PostForm,
		) != 1 || len(request.PostForm["token"]) != 1 || !validRegistrationChallenge(request.PostForm.Get("token")) {
		http.Error(w, "This GitHub App setup link is invalid.", http.StatusBadRequest)
		return
	}
	operator.openLaunch(w, request, identity, origin, sha256.Sum256([]byte(request.PostForm.Get("token"))))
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
	origin string,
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
		Name, Action, Manifest string
		Previews               bool
	}{Name: record.Name, Action: challenge.formAction(form), Manifest: form.ManifestJSON, Previews: record.Previews})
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

func writeRegistrationPage(w http.ResponseWriter, page *template.Template, data any) {
	var output bytes.Buffer
	if err := page.Execute(&output, data); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(output.Bytes())
}
