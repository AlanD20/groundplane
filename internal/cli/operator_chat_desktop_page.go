package cli

import (
	"html/template"
	"net/http"
)

type chatDesktopPage struct {
	Title, Detail, ReturnURL string
	Connect                  bool
}

func setChatDesktopHeaders(header http.Header) {
	header.Set("Cache-Control", "no-store")
	header.Set("Referrer-Policy", "no-referrer")
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("X-Frame-Options", "DENY")
	header.Set(
		"Content-Security-Policy",
		"default-src 'none'; script-src 'self'; connect-src 'self'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'",
	)
}

var chatDesktopTemplate = template.Must(template.New("desktop").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{.Title}} · Groundplane</title>
<style>
:root { color-scheme: light dark; font-family: system-ui, sans-serif; }
body { margin: 0; min-height: 100vh; display: grid; place-items: center; padding: 1.5rem; box-sizing: border-box; }
main { max-width: 32rem; width: 100%; padding: 2rem; box-sizing: border-box; border: 1px solid GrayText; border-radius: 0.75rem; }
h1 { margin: 0 0 1rem; font-size: 1.6rem; }
p { line-height: 1.5; margin: 0 0 1.25rem; }
a { font-weight: 600; }
</style>
{{if .Connect}}<script defer src="/connect.js"></script>{{end}}
</head>
<body>
<main>
<h1>{{.Title}}</h1>
<p id="detail" role="status">{{.Detail}}</p>
{{if .Connect}}
<noscript><p>JavaScript is required to send the one-time setup code.</p></noscript>
{{end}}
<a href="{{.ReturnURL}}">Return to Groundplane</a>
</main>
</body>
</html>`))

const chatDesktopScript = `"use strict";
(async () => {
  const code = window.location.hash.slice(1);
  window.history.replaceState(null, "", "/connect");
  const detail = document.getElementById("detail");
  if (!/^[A-Za-z0-9_-]{43}$/.test(code)) {
    detail.textContent = "Choose Continue with ChatGPT in Groundplane to start a new connection.";
    return;
  }
  detail.textContent = "Checking your Groundplane setup link…";
  try {
    // Send an Origin header while keeping the local page private from the provider.
    const response = await fetch("/connect", {
      method: "POST",
      mode: "same-origin",
      referrerPolicy: "same-origin",
      redirect: "error",
      body: new URLSearchParams({code}),
    });
    if (response.status === 409) {
      detail.textContent = "A connection is already in progress. Finish the open ChatGPT sign-in first.";
      return;
    }
    if (!response.ok) {
      detail.textContent = "The setup link is unavailable. Check that the helper points to this Console, then start again.";
      return;
    }
    const {authorization} = await response.json();
    const target = new URL(authorization);
    if (target.origin !== "https://auth.openai.com" || target.pathname !== "/api/accounts/authorize") {
      throw new Error("Invalid authorization URL");
    }
    window.location.replace(target.href);
  } catch {
    detail.textContent = "ChatGPT sign-in could not start. Restart the helper and try again.";
  }
})();`

func renderChatDesktopPage(w http.ResponseWriter, status int, page chatDesktopPage) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_ = chatDesktopTemplate.Execute(w, page)
}
