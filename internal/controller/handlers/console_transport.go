package handlers

import (
	"net"
	"net/http"
)

func consoleHTTPS(request *http.Request) bool {
	if request.TLS != nil {
		return true
	}
	// Only the Controller host's local TLS proxy may assert HTTPS. Check
	// the socket peer and require one unambiguous assertion.
	peer, _, err := net.SplitHostPort(request.RemoteAddr)
	if err != nil || !net.ParseIP(peer).IsLoopback() {
		return false
	}
	protocols := request.Header.Values("X-Forwarded-Proto")
	return len(protocols) == 1 && protocols[0] == "https"
}
