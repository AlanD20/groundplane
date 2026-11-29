package publicingress

import (
	"bufio"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestEdgeRelayForwardsOnlyItsExactPublishedOrigin(t *testing.T) {
	origin := privateOriginFixture()
	origin.Serving = true
	capture := Receipt{RuntimeID: strings.Repeat("a", 64), Revision: 10, Digest: "sha256:" + strings.Repeat("b", 64)}
	routeKey := strings.Repeat("c", 64)
	approved := "10.90.0.12:8443"
	seen := make(chan *http.Request, 4)
	transport := &http.Transport{
		DialTLSContext: func(_ context.Context, _, address string) (net.Conn, error) {
			if address != approved {
				return nil, fmt.Errorf("unexpected dial address %q", address)
			}
			client, server := net.Pipe()
			go func() {
				defer server.Close()
				request, err := http.ReadRequest(bufio.NewReader(server))
				if err != nil {
					return
				}
				defer request.Body.Close()
				seen <- request
				_, _ = fmt.Fprint(server, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n"+
					PrivateOriginTokenHeader+": hidden\r\n\r\nOK")
			}()
			return client, nil
		},
	}
	defer transport.CloseIdleConnections()
	binding := EdgeOriginBinding{Capture: capture, RouteKey: routeKey,
		Origin: origin, Client: &PrivateOriginClient{address: approved, transport: transport}}
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	peer := netip.MustParseAddr("10.91.0.2")
	for _, check := range []struct {
		name, peerAddress, routeHeader string
		revision                       int64
		serving                        bool
		missingKey, missingState       bool
		status                         int
	}{
		{"exact", peer.String(), routeKey, capture.Revision, true, false, false, http.StatusOK},
		{"untrusted peer", "10.91.0.3", routeKey, capture.Revision, true, false, false, http.StatusNotFound},
		{"foreign route key", peer.String(), strings.Repeat("d", 64), capture.Revision, true, false, false, http.StatusNotFound},
		{"unbound capture", peer.String(), routeKey, capture.Revision + 1, true, false, false, http.StatusBadGateway},
		{"preparation only", peer.String(), routeKey, capture.Revision, false, false, false, http.StatusBadGateway},
		{"missing route key", peer.String(), routeKey, capture.Revision, true, true, false, http.StatusNotFound},
		{"missing state", peer.String(), routeKey, capture.Revision, true, false, true, http.StatusBadGateway},
	} {
		t.Run(check.name, func(t *testing.T) {
			selected := binding
			selected.Origin.Serving = check.serving
			bindings, err := NewEdgeOriginBindings([]EdgeOriginBinding{selected})
			if err != nil {
				t.Fatal(err)
			}
			active := capture
			active.Revision = check.revision
			source := &relaySource{root: root, routes: []relayRoute{{receipt: active, routeOrigin: routeOrigin{
				host: origin.Host, path: origin.Path, routeKey: routeKey, private: true,
			}}}}
			path := strings.TrimSuffix(origin.Path, "*")
			request := httptest.NewRequest(http.MethodGet, path+"?q=value", nil)
			request.Host = origin.Host
			request.RemoteAddr = check.peerAddress + ":1234"
			if !check.missingKey {
				request.Header.Set(ingressexecution.PrivateRouteHeader, check.routeHeader)
			}
			request.Header.Set(PrivateOriginTokenHeader, "request supplied")
			request.Header.Set(PrivateOriginNonceHeader, "request supplied")
			response := httptest.NewRecorder()
			var sourceBindings func() *EdgeOriginBindings
			if !check.missingState {
				sourceBindings = func() *EdgeOriginBindings { return bindings }
			}
			newRelay(source, peer, sourceBindings).ServeHTTP(response, request)
			if response.Code != check.status {
				t.Fatalf("status %d, want %d", response.Code, check.status)
			}
			if response.Header().Get(PrivateOriginTokenHeader) != "" {
				t.Fatal("private authorization leaked towards Caddy")
			}
			select {
			case got := <-seen:
				if check.status != http.StatusOK || got.Host != origin.Host || got.URL.RawQuery != "q=value" ||
					got.Header.Get(PrivateOriginTokenHeader) != hex.EncodeToString(origin.Token[:]) ||
					got.Header.Get(PrivateOriginNonceHeader) != "" ||
					got.Header.Get(ingressexecution.PrivateRouteHeader) != "" {
					t.Fatalf("proxy did not use the exact trusted publication, status %d", check.status)
				}
			default:
				if check.status == http.StatusOK {
					t.Fatal("approved request did not reach the private origin")
				}
			}
		})
	}
}

func TestEdgeRelayKeepsUpgradedConnectionThroughWithdrawal(t *testing.T) {
	origin := privateOriginFixture()
	capture := Receipt{RuntimeID: strings.Repeat("a", 64), Revision: 10, Digest: "sha256:" + strings.Repeat("b", 64)}
	routeKey := strings.Repeat("c", 64)
	peer := netip.MustParseAddr("10.91.0.2")
	approved := "10.90.0.12:8443"
	frontend, frontendProxy := net.Pipe()
	backend, backendProxy := net.Pipe()
	deadline := time.Now().Add(3 * time.Second)
	for _, conn := range []net.Conn{frontend, frontendProxy, backend, backendProxy} {
		defer conn.Close()
		if err := conn.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}
	transport := &http.Transport{DialTLSContext: func(_ context.Context, _, address string) (net.Conn, error) {
		if address != approved {
			return nil, fmt.Errorf("unexpected dial address %q", address)
		}
		return backendProxy, nil
	}}
	defer transport.CloseIdleConnections()
	binding := EdgeOriginBinding{Capture: capture, RouteKey: routeKey,
		Origin: origin, Client: &PrivateOriginClient{address: approved, transport: transport}}
	serving, err := NewEdgeOriginBindings([]EdgeOriginBinding{binding})
	if err != nil {
		t.Fatal(err)
	}
	binding.Origin.Serving = false
	withdrawn, err := NewEdgeOriginBindings([]EdgeOriginBinding{binding})
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var current atomic.Pointer[EdgeOriginBindings]
	current.Store(serving)
	source := &relaySource{root: root, routes: []relayRoute{{receipt: capture, routeOrigin: routeOrigin{
		host: origin.Host, path: origin.Path, routeKey: routeKey, private: true,
	}}}}
	relay := newRelay(source, peer, current.Load)
	newRequest := func() *http.Request {
		request := httptest.NewRequest(http.MethodGet, "/app/live", nil)
		request.Host, request.RemoteAddr = origin.Host, peer.String()+":1234"
		request.Header.Set(ingressexecution.PrivateRouteHeader, routeKey)
		return request
	}
	request := newRequest()
	request.Header.Set("Connection", "Upgrade")
	request.Header.Set("Upgrade", "websocket")
	done := make(chan struct{})
	go func() {
		defer close(done)
		relay.ServeHTTP(
			privateOriginTestUpgrade{ResponseRecorder: httptest.NewRecorder(), conn: frontendProxy},
			request,
		)
	}()
	backendReader := bufio.NewReader(backend)
	upgrade, err := http.ReadRequest(backendReader)
	if err != nil {
		t.Fatal(err)
	}
	defer upgrade.Body.Close()
	if upgrade.Header.Get("Upgrade") != "websocket" {
		t.Fatal("private transport lost the WebSocket upgrade")
	}
	if _, err := io.WriteString(backend, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	frontendReader := bufio.NewReader(frontend)
	upgraded, err := http.ReadResponse(frontendReader, request)
	if err != nil || upgraded.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("edge did not upgrade: %v", err)
	}
	current.Store(withdrawn)
	response := httptest.NewRecorder()
	relay.ServeHTTP(response, newRequest())
	if response.Code != http.StatusBadGateway {
		t.Fatalf("withdrawn route accepted a new request: %d", response.Code)
	}
	frame := []byte{0x8a, 0x01, 'p'}
	if _, err := backend.Write(frame); err != nil {
		t.Fatal(err)
	}
	observed := make([]byte, len(frame))
	if _, err := io.ReadFull(frontendReader, observed); err != nil || string(observed) != string(frame) {
		t.Fatalf("held WebSocket did not receive its frame: %v", err)
	}
	_ = frontend.Close()
	<-done
}
