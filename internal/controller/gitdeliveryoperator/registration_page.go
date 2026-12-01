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
  color-scheme: light dark;
  --background: light-dark(#f8f5fc, #1d1728);
  --foreground: light-dark(#261c32, #f7f3fc);
  --card: light-dark(#ffffff, #282033);
  --muted: light-dark(#71617e, #c1b3cf);
  --border: light-dark(#e0d5ea, #493b58);
  --primary: light-dark(#7441b6, #c4a3ff);
  --primary-text: light-dark(#ffffff, #100d17);
}
:root[data-theme="light"] { color-scheme: light; }
:root[data-theme="dark"] { color-scheme: dark; }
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
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: .75rem;
  border-top: 1px solid var(--border);
  margin-top: 1.5rem;
  padding-top: 1rem;
}
.back { color: var(--primary); font-weight: 600; }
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
:is(button, a):focus-visible { outline: 2px solid var(--primary); outline-offset: 3px; }
button:disabled { opacity: .55; cursor: default; }
`

var registrationPageStylePolicy = func() string {
	digest := sha256.Sum256([]byte(registrationPageStyles))
	return "; style-src 'sha256-" + base64.StdEncoding.EncodeToString(digest[:]) + "'"
}()

const registrationPageHead = `<!doctype html>
<html lang="en"{{if .Theme}} data-theme="{{.Theme}}"{{end}}>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>` + registrationPageStyles + `</style>
<title>{{.Title}} · Groundplane</title>
</head>
<body><main><p class="brand">Groundplane</p>
<h1>{{.Title}}</h1>
`

type registrationPageContext struct {
	Title, Theme, Back string
}

var launchPage = template.Must(template.New("githubRegistration").Parse(
	`{{define "head"}}` + registrationPageHead + `{{end}}
{{template "head" .}}
<p>Review the App permissions before continuing to GitHub.</p>
<form method="post" action="{{.Action}}"><input id="token" name="token" type="hidden">
<input id="theme" name="theme" type="hidden" disabled>
<a class="back" href="{{.Back}}">Back to Console</a>
<button id="continue" disabled>Review permissions</button></form>
<noscript><p>Enable JavaScript to open this one-time setup link.</p></noscript>
<script nonce="{{.Nonce}}">
const handoff = /^#([A-Za-z0-9_-]{43})(?:\.(light|dark))?$/.exec(location.hash);
history.replaceState(null, "", location.pathname + location.search);
let theme = handoff?.[2];
if (!theme) {
  try { theme = localStorage.getItem("groundplane-theme"); } catch {}
}
if (theme === "light" || theme === "dark") {
  document.documentElement.dataset.theme = theme;
  const field = document.getElementById("theme");
  field.value = theme;
  field.disabled = false;
}
if (handoff) {
  document.getElementById("token").value = handoff[1];
  document.getElementById("continue").disabled = false;
}
</script></main></body></html>`))

var approvalPage = template.Must(template.New("githubRegistrationReview").Parse(
	`{{define "head"}}` + registrationPageHead + `{{end}}
{{template "head" .}}
<p>Register <strong>{{.Name}}</strong> as a private GitHub App. After approval, choose which repositories it can access.</p>
<h2>Repository permissions</h2>
<ul><li>Start and track deployment workflows</li><li>Read source code</li>
<li>Find repository runners</li><li>Read repository metadata</li>
{{if .Previews}}<li>Read pull requests for previews</li>{{end}}</ul>
<form method="post" action="{{.Action}}"><input name="manifest" type="hidden" value="{{.Manifest}}">
<a class="back" href="{{.Back}}">Back to Console</a>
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
