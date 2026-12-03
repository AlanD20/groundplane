package handlers

import (
	"net/http"
	"net/http/httptest"
	"testing"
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
