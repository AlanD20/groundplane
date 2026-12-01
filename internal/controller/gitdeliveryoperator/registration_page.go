package gitdeliveryoperator

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"html/template"
	"net/http"
)

const registrationPageStyles = `
:root {
  color-scheme: light;
  --background: #f8f5fc;
  --foreground: #261c32;
  --card: #ffffff;
  --muted: #71617e;
  --border: #e0d5ea;
  --primary: #7441b6;
  --primary-text: #ffffff;
}
@media (prefers-color-scheme: dark) {
  :root {
    color-scheme: dark;
    --background: #1d1728;
    --foreground: #f7f3fc;
    --card: #282033;
    --muted: #c1b3cf;
    --border: #493b58;
    --primary: #c4a3ff;
    --primary-text: #100d17;
  }
}
* { box-sizing: border-box; }
body {
  margin: 0;
  min-height: 100svh;
  display: grid;
  place-items: center;
  padding: clamp(1rem, 5vw, 2rem);
  background: var(--background);
  color: var(--foreground);
  font: 400 1rem/1.5 "IBM Plex Sans", system-ui, sans-serif;
}
main {
  width: min(100%, 32rem);
  padding: clamp(1.25rem, 5vw, 2rem);
  background: var(--card);
  border: 1px solid var(--border);
  border-radius: .875rem;
  overflow-wrap: anywhere;
}
.brand {
  margin: 0 0 .75rem;
  color: var(--primary);
  font-weight: 650;
  font-size: .875rem;
}
h1 { margin: 0; font-size: 1.5rem; line-height: 1.25; }
h2 { margin: 1.25rem 0 .25rem; font-size: .9375rem; }
p, ul { color: var(--muted); }
p { margin: .625rem 0 0; }
strong { color: var(--foreground); }
ul { margin: .375rem 0; padding-inline-start: 1.25rem; }
form {
  display: flex;
  justify-content: flex-end;
  border-top: 1px solid var(--border);
  margin-top: 1.5rem;
  padding-top: 1rem;
}
button {
  background: var(--primary);
  color: var(--primary-text);
  border: 1px solid transparent;
  border-radius: .5rem;
  padding: .5rem .875rem;
  min-height: 2.5rem;
  font: inherit;
  font-weight: 600;
  cursor: pointer;
}
button:focus-visible { outline: 2px solid var(--primary); outline-offset: 3px; }
button:disabled { opacity: .55; cursor: default; }
`

var registrationPageStylePolicy = func() string {
	digest := sha256.Sum256([]byte(registrationPageStyles))
	return "; style-src 'sha256-" + base64.StdEncoding.EncodeToString(digest[:]) + "'"
}()

const registrationPageHead = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>` + registrationPageStyles + `</style>
<title>{{.}} · Groundplane</title>
</head>
<body><main><p class="brand">Groundplane</p>
<h1>{{.}}</h1>
`

var launchPage = template.Must(template.New("githubRegistration").Parse(
	`{{define "head"}}` + registrationPageHead + `{{end}}
{{template "head" "Create GitHub App"}}
<p>Review the App permissions before continuing to GitHub.</p>
<form method="post" action="{{.Action}}"><input id="token" name="token" type="hidden">
<button id="continue" disabled>Review permissions</button></form>
<noscript><p>Enable JavaScript to open this one-time setup link.</p></noscript>
<script nonce="{{.Nonce}}">
const token = location.hash.slice(1);
history.replaceState(null, "", location.pathname + location.search);
if (/^[A-Za-z0-9_-]{43}$/.test(token)) {
  document.getElementById("token").value = token;
  document.getElementById("continue").disabled = false;
}
</script></main></body></html>`))

var approvalPage = template.Must(template.New("githubRegistrationReview").Parse(
	`{{define "head"}}` + registrationPageHead + `{{end}}
{{template "head" "Approve GitHub App creation"}}
<p>Register <strong>{{.Name}}</strong> as a private GitHub App. After approval, choose which repositories it can access.</p>
<h2>Repository permissions</h2>
<ul><li>Start and track deployment workflows</li><li>Read source code</li>
<li>Find repository runners</li><li>Read repository metadata</li>
{{if .Previews}}<li>Read pull requests for previews</li>{{end}}</ul>
<form method="post" action="{{.Action}}"><input name="manifest" type="hidden" value="{{.Manifest}}">
<button>Continue to GitHub</button></form></main></body></html>`))

func writeRegistrationPage(w http.ResponseWriter, page *template.Template, data any) {
	var output bytes.Buffer
	if err := page.Execute(&output, data); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Security-Policy", w.Header().Get("Content-Security-Policy")+registrationPageStylePolicy)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(output.Bytes())
}
