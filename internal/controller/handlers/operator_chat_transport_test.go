package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatauth"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestOperatorChatRequiresTLSOrLocalProxy(t *testing.T) {
	tests := []struct {
		name      string
		url       string
		peer      string
		protocols []string
		want      bool
	}{
		{name: "direct TLS", url: "https://console", peer: "192.0.2.1:4096", want: true},
		{name: "plain loopback", url: "http://console", peer: "127.0.0.1:4096"},
		{name: "LAN spoof", url: "http://console", peer: "192.0.2.1:4096", protocols: []string{"https"}},
		{name: "local TLS proxy", url: "http://console", peer: "[::1]:4096", protocols: []string{"https"}, want: true},
		{name: "ambiguous proxy", url: "http://console", peer: "127.0.0.1:4096", protocols: []string{"https", "http"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, test.url, nil)
			request.RemoteAddr = test.peer
			for _, protocol := range test.protocols {
				request.Header.Add("X-Forwarded-Proto", protocol)
			}
			if got := operatorChatHTTPS(request); got != test.want {
				t.Fatalf("secure transport = %t, want %t", got, test.want)
			}
		})
	}
}

func TestOperatorChatSetupOpensSecureBrowserSession(t *testing.T) {
	const origin = "https://127.0.0.1:8443"
	values := make(chatSetupTestStore)
	newServer := func() *Server {
		t.Helper()
		auth, err := operatorchatauth.New(t.Context(), "", values,
			func(context.Context) ([]operatorchat.Host, error) { return nil, nil })
		if err != nil {
			t.Fatal(err)
		}
		connections := operatorchat.NewConnections(values, nil)
		return New(nil, nil, Options{OperatorChat: OperatorChatOptions{
			Auth: auth, Chat: operatorchat.New(auth, connections, nil, nil, nil), Connections: connections,
		}})
	}
	server := newServer()
	call := func(method, path, body string, cookie *http.Cookie, want int) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest(method, origin+"/api/v1/operator-chat"+path, strings.NewReader(body))
		if method == http.MethodPost {
			request.Header.Set("Origin", origin)
		}
		if body != "" {
			request.Header.Set("Content-Type", "application/json")
		}
		if cookie != nil {
			request.AddCookie(cookie)
		}
		response := httptest.NewRecorder()
		server.Mux.ServeHTTP(response, request)
		if response.Code != want {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, response.Code, want, response.Body)
		}
		return response
	}
	status := func(response *httptest.ResponseRecorder) api.OperatorChatStatus {
		t.Helper()
		var actual api.OperatorChatStatus
		if err := json.Unmarshal(response.Body.Bytes(), &actual); err != nil {
			t.Fatal(err)
		}
		return actual
	}
	if status(call(http.MethodGet, "", "", nil, 200)).Enabled {
		t.Fatal("enabled chat on a fresh Controller")
	}
	call(http.MethodPost, "/browser", "", nil, 403)
	call(http.MethodPost, "/setup", `{"origin":"https://127.0.0.2:8443"}`, nil, 403)
	enabled := status(call(http.MethodPost, "/setup", `{"origin":"`+origin+`"}`, nil, 200))
	if !enabled.Enabled || !enabled.Available || enabled.Authenticated || enabled.Origin != origin {
		t.Fatalf("unexpected setup status: %+v", enabled)
	}

	cookies := call(http.MethodPost, "/browser", "", nil, 204).Result().Cookies()
	if len(cookies) != 1 || !cookies[0].Secure || !cookies[0].HttpOnly {
		t.Fatal("expected an HttpOnly Secure session cookie")
	}
	server = newServer()
	if saved := status(call(http.MethodGet, "", "", cookies[0], 200)); !saved.Authenticated || saved.Origin != origin {
		t.Fatalf("expected the saved setup and browser identity after restart: %+v", saved)
	}
}

type chatSetupTestStore map[string][]byte

func (store chatSetupTestStore) Get(_ context.Context, key string) ([]byte, int64, error) {
	if value, ok := store[key]; ok {
		return value, 1, nil
	}
	return nil, 0, nil
}

func (store chatSetupTestStore) Apply(
	_ context.Context,
	checks map[string]int64,
	changes map[string][]byte,
) (bool, error) {
	for key, revision := range checks {
		if _, ok := store[key]; ok != (revision == 1) {
			return false, nil
		}
	}
	for key, value := range changes {
		store[key] = value
	}
	return true, nil
}

func TestOperatorChatSetupRejectsUnverifiedBrowserRequests(t *testing.T) {
	const console = "https://100.70.0.1:8443"
	for _, test := range []struct {
		name, target, origin, fetchSite string
		want                            bool
	}{
		{"verified TLS", console, console, "same-origin", true},
		{"CLI with matching origin", console, console, "", true},
		{"HTTP", "http://100.70.0.1:8443", console, "same-origin", false},
		{"missing origin", console, "", "same-origin", false},
		{"cross-site", console, console, "cross-site", false},
		{"different host", console, "https://100.70.0.2:8443", "same-origin", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, test.target, nil)
			request.Header.Set("Origin", test.origin)
			request.Header.Set("Sec-Fetch-Site", test.fetchSite)
			if got := operatorChatRequestMatches(request, test.origin); got != test.want {
				t.Fatalf("verified Console request = %t, want %t", got, test.want)
			}
		})
	}
}
