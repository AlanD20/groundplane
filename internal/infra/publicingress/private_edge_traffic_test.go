package publicingress

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestPrivateEdgeCutoverPreservesHeldWebSocket(t *testing.T) {
	listen := netip.MustParseAddrPort("10.91.0.1:29081")
	peer := netip.MustParseAddr("10.91.0.2")
	const approved = "10.90.0.12:8443"

	front, frontProxy := net.Pipe()
	back, backProxy := net.Pipe()
	deadline := time.Now().Add(3 * time.Second)
	for _, conn := range []net.Conn{front, frontProxy, back, backProxy} {
		defer conn.Close()
		if err := conn.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}
	transport := &http.Transport{DialTLSContext: func(_ context.Context, _, address string) (net.Conn, error) {
		if address != approved {
			return nil, fmt.Errorf("unexpected private origin %q", address)
		}
		return backProxy, nil
	}}
	defer transport.CloseIdleConnections()
	binding, caddy := drainTestPublication(t, listen, transport, 10)
	binding.Client.address = approved
	origin := binding.Origin
	nextTransport := &http.Transport{DisableKeepAlives: true, DialTLSContext: dialTestDestination}
	defer nextTransport.CloseIdleConnections()
	next, _ := drainTestPublication(t, listen, nextTransport, 11)
	bindings, err := NewEdgeOriginBindings([]EdgeOriginBinding{binding, next})
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := root.Chmod(".", 0o700); err != nil {
		t.Fatal(err)
	}
	store := &Store{stateRoot: root.Name()}
	writeObservationFixture(t, store, caddy, caddy, binding.Capture, next.Capture, false, true)
	var active atomic.Pointer[EdgeOriginBindings]
	active.Store(bindings)
	traffic := &privateEdgeTraffic{process: [16]byte{1}}
	count := func() uint64 {
		traffic.mu.Lock()
		defer traffic.mu.Unlock()
		return traffic.active[origin.ReleaseID]
	}
	source := &relaySource{root: root, listen: listen, traffic: traffic}
	relay := newRelay(source, peer, active.Load)
	request := func() *http.Request {
		req := httptest.NewRequest(http.MethodGet, "/app/live", nil)
		req.Host, req.RemoteAddr = origin.Host, peer.String()+":1234"
		req.Header.Set(ingressexecution.PrivateRouteHeader, binding.RouteKey)
		return req
	}

	up := request()
	up.Header.Set("Connection", "Upgrade")
	up.Header.Set("Upgrade", "websocket")
	up.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	up.Header.Set("Sec-WebSocket-Version", "13")
	done := make(chan struct{})
	go func() {
		defer close(done)
		relay.ServeHTTP(privateOriginTestUpgrade{ResponseRecorder: httptest.NewRecorder(), conn: frontProxy}, up)
	}()
	upgrade, err := http.ReadRequest(bufio.NewReader(back))
	if err != nil {
		t.Fatal(err)
	}
	defer upgrade.Body.Close()
	if upgrade.Header.Get("Sec-WebSocket-Key") != "dGhlIHNhbXBsZSBub25jZQ==" {
		t.Fatal("the backend did not receive the WebSocket handshake")
	}
	if upgrade.Header.Get(ingressexecution.PrivateRouteHeader) != "" {
		t.Fatal("the route key reached the application")
	}
	if _, err := io.WriteString(back, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+
		"Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(front)
	response, err := http.ReadResponse(reader, up)
	if err != nil || response.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("the relay did not upgrade the connection: %v", err)
	}
	if active := count(); active != 1 {
		t.Fatalf("held WebSocket count = %d, want 1", active)
	}
	writeObservationFixture(t, store, caddy, nil, next.Capture, Receipt{}, false, false)
	replacement := httptest.NewRecorder()
	relay.ServeHTTP(replacement, request())
	if replacement.Code != http.StatusOK || replacement.Body.String() != "destination" || count() != 1 {
		t.Fatalf("cutover response %d %q with %d old connections", replacement.Code, replacement.Body.String(), count())
	}

	active.Store(nil)
	rejected := httptest.NewRecorder()
	relay.ServeHTTP(rejected, request())
	if rejected.Code != http.StatusBadGateway || count() != 1 {
		t.Fatalf("withdrawn origin handled new traffic: status %d, count %d",
			rejected.Code, count())
	}
	closeFrame := []byte{0x88, 0x02, 0x03, 0xe8} // WebSocket normal closure.
	if _, err := back.Write(closeFrame); err != nil {
		t.Fatal(err)
	}
	var received [4]byte
	if _, err := io.ReadFull(reader, received[:]); err != nil || string(received[:]) != string(closeFrame) {
		t.Fatalf("held WebSocket lost its close frame: %v", err)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(time.Until(deadline)):
		t.Fatal("the WebSocket did not finish before its deadline")
	}
	if active := count(); active != 0 {
		t.Fatalf("closed WebSocket count = %d, want 0", active)
	}
}

func dialTestDestination(_ context.Context, _, address string) (net.Conn, error) {
	if address != "10.91.0.20:29081" {
		return nil, fmt.Errorf("unexpected destination %q", address)
	}
	client, backend := net.Pipe()
	go func() {
		defer backend.Close()
		if err := backend.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
			return
		}
		request, err := http.ReadRequest(bufio.NewReader(backend))
		if err != nil {
			return
		}
		defer request.Body.Close()
		if request.Header.Get(ingressexecution.PrivateRouteHeader) != "" {
			return
		}
		_, _ = io.WriteString(backend, "HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\ndestination")
	}()
	return client, nil
}
