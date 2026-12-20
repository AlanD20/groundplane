package handlers

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/AlanD20/groundplane/internal/controller/hostterminal"
	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
)

func TestTerminalBehindLocalHTTPSProxy(t *testing.T) {
	server := New(nil, nil, Options{HostTerminals: &hostterminal.Manager{}})
	for _, tc := range []struct {
		peer, origin string
		allowed      bool
	}{
		{"127.0.0.1:8081", "https://console.example", true},
		{"127.0.0.1:8081", "http://console.example", false},
		{"127.0.0.1:8081", "https://other.example", false},
		{"192.0.2.1:8081", "https://console.example", false},
	} {
		t.Run(tc.peer+" "+tc.origin, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "http://console.example/api/v1/host/terminal", nil)
			r.RemoteAddr = tc.peer
			r.Header.Set("X-Forwarded-Proto", "https")
			r.Header.Set("Origin", tc.origin)
			r.Header.Set("Sec-Fetch-Site", "same-origin")
			w := httptest.NewRecorder()
			opened := false
			server.ownHostTerminalRequest(humago.NewContext(&huma.Operation{}, r, w), func(ctx huma.Context) {
				opened = true
				if ctx.Context().Value(terminalSecureContextKey{}) != true {
					t.Error("proxied HTTPS requires a Secure owner cookie")
				}
			})
			if opened != tc.allowed || (!opened && w.Code != http.StatusForbidden) {
				t.Fatalf("open passed = %t, status = %d", opened, w.Code)
			}

			// A missing session reaches ID validation only after the stream origin check.
			r.Method = http.MethodGet
			r.SetPathValue("id", "invalid")
			w = httptest.NewRecorder()
			server.streamHostTerminal(w, r)
			want := http.StatusForbidden
			if tc.allowed {
				want = http.StatusNotFound
			}
			if w.Code != want {
				t.Fatalf("stream status = %d, want %d", w.Code, want)
			}
		})
	}
}
