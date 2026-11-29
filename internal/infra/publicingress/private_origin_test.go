package publicingress

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestPrivateOriginProvesExactPreparedRoute(t *testing.T) {
	route := privateOriginFixture()
	route.Serving = false
	probes := 0
	handler := privateOriginTestHandler(route)
	handler.probe = func(_ context.Context, observed netip.AddrPort) error {
		probes++
		if observed != route.Workload {
			t.Errorf("probed %s instead of the approved workload", observed)
		}
		return nil
	}
	nonce := strings.Repeat("ef", 32)
	checks := []struct {
		name   string
		change func(*http.Request)
		status int
	}{
		{name: "exact prepared route", status: http.StatusOK},
		{name: "plaintext", change: func(request *http.Request) { request.TLS = nil }, status: http.StatusNotFound},
		{name: "unverified peer", change: func(request *http.Request) { request.TLS.VerifiedChains = nil },
			status: http.StatusNotFound},
		{name: "wrong revision", change: func(request *http.Request) {
			request.Header.Set(PrivateOriginRevisionHeader, "4")
		}, status: http.StatusNotFound},
		{name: "wrong token", change: func(request *http.Request) {
			request.Header.Set(PrivateOriginTokenHeader, strings.Repeat("de", 32))
		}, status: http.StatusNotFound},
		{name: "wrong host", change: func(request *http.Request) { request.Host = "other.gp.test" },
			status: http.StatusNotFound},
		{name: "duplicate nonce", change: func(request *http.Request) {
			request.Header.Add(PrivateOriginNonceHeader, nonce)
		}, status: http.StatusNotFound},
		{name: "request selects socket", change: func(request *http.Request) {
			request.URL.RawQuery = "origin=10.142.0.22:80"
		}, status: http.StatusNotFound},
		{name: "staged application request", change: func(request *http.Request) {
			request.Method, request.URL.Path = http.MethodGet, "/app/health"
		}, status: http.StatusNotFound},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			request := privateOriginTestRequest(t, route, http.MethodPost, PrivateOriginChallengePath)
			request.Header.Set(PrivateOriginNonceHeader, nonce)
			if check.change != nil {
				check.change(request)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != check.status {
				t.Fatalf("status = %d, want %d", response.Code, check.status)
			}
			if check.status == http.StatusOK {
				var proof PrivateOriginProof
				if err := json.Unmarshal(response.Body.Bytes(), &proof); err != nil {
					t.Fatal(err)
				}
				want := PrivateOriginProof{
					Nonce: nonce, Revision: route.Revision, Host: route.Host, Path: route.Path,
					ReleaseID: route.ReleaseID, ProxyDigest: route.ProxyDigest, Workload: route.Workload,
				}
				if proof != want || strings.Contains(response.Body.String(), hex.EncodeToString(route.Token[:])) ||
					response.Header().Get("Cache-Control") != "no-store" {
					t.Fatal("challenge did not return a disposable proof of the exact route and nonce")
				}
			}
		})
	}
	if probes != 1 {
		t.Fatalf("observed %d workload probes, want only the authorized challenge", probes)
	}
	handler.probe = func(context.Context, netip.AddrPort) error { return io.ErrClosedPipe }
	request := privateOriginTestRequest(t, route, http.MethodPost, PrivateOriginChallengePath)
	request.Header.Set(PrivateOriginNonceHeader, nonce)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusBadGateway || strings.Contains(response.Body.String(), nonce) {
		t.Fatal("unreachable origin returned a readiness proof")
	}
}

func TestPrivateOriginOnlyProxiesApprovedWorkload(t *testing.T) {
	route := privateOriginFixture()
	handler := privateOriginTestHandler(route)
	requests := 0
	handler.transport = privateOriginTestTransport(func(request *http.Request) (*http.Response, error) {
		requests++
		if request.URL.Scheme != "http" || request.URL.Host != route.Workload.String() ||
			request.URL.RequestURI() != "/app/show?page=1" || request.Host != "APP.GP.TEST:443" {
			t.Error("forwarded request did not preserve its approved authority, path, query and exact proxy socket")
		}
		if request.Header.Get(PrivateOriginTokenHeader) != "" ||
			request.Header.Get(PrivateOriginRevisionHeader) != "" ||
			request.Header.Get("X-Groundplane-Relay-Origin") != "" ||
			request.Trailer.Get(PrivateOriginNonceHeader) != "" ||
			request.Header.Get("X-Forwarded-Proto") != "https" {
			t.Error("application request retained private headers or lost trusted forwarding metadata")
		}
		return &http.Response{
			StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("approved response")),
			Header:  http.Header{"X-Groundplane-Private-Extra": {"hidden"}},
			Trailer: http.Header{PrivateOriginNonceHeader: {"hidden"}, "X-App-Trailer": {"visible"}},
		}, nil
	})
	request := privateOriginTestRequest(t, route, http.MethodGet, "/app/show?page=1")
	request.Host = "APP.GP.TEST:443"
	request.Header.Set("X-Groundplane-Relay-Origin", "10.142.0.23:80")
	request.Header.Set("X-Forwarded-Proto", "https")
	request.Trailer = http.Header{PrivateOriginNonceHeader: {strings.Repeat("ef", 32)}}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	result := response.Result()
	defer result.Body.Close()
	if response.Body.String() != "approved response" || result.Header.Get("X-Groundplane-Private-Extra") != "" ||
		result.Trailer.Get(PrivateOriginNonceHeader) != "" || result.Trailer.Get("X-App-Trailer") != "visible" {
		t.Fatal("application response leaked private metadata or lost an application trailer")
	}
	for _, target := range []string{"/another", "/app/%2e%2e/another", "/app//another", "http://other.gp.test/app/show"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, privateOriginTestRequest(t, route, http.MethodGet, target))
		if response.Code != http.StatusNotFound {
			t.Fatalf("forwarded unauthorized request %q", target)
		}
	}
	if requests != 1 {
		t.Fatalf("sent %d requests to the workload, want only the authorized request", requests)
	}
}

func TestPrivateOriginPreservesWebSocketUpgrade(t *testing.T) {
	route := privateOriginFixture()
	handler := privateOriginTestHandler(route)
	edge, edgeProxy := net.Pipe()
	workload, workloadProxy := net.Pipe()
	defer edge.Close()
	defer edgeProxy.Close()
	defer workload.Close()
	defer workloadProxy.Close()
	deadline := time.Now().Add(2 * time.Second)
	for _, conn := range []net.Conn{edge, edgeProxy, workload, workloadProxy} {
		if err := conn.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}
	handler.transport = privateOriginTestTransport(func(request *http.Request) (*http.Response, error) {
		if request.URL.Host != route.Workload.String() || request.Header.Get("Upgrade") != "websocket" {
			t.Error("WebSocket upgrade reached a different workload or lost the upgrade header")
		}
		return &http.Response{
			StatusCode: http.StatusSwitchingProtocols, Body: workloadProxy,
			Header: http.Header{
				"Connection":             {"Upgrade"},
				"Upgrade":                {"websocket"},
				PrivateOriginNonceHeader: {"hidden"},
			},
		}, nil
	})
	request := privateOriginTestRequest(t, route, http.MethodGet, "/app/live")
	request.Header.Set("Connection", "Upgrade")
	request.Header.Set("Upgrade", "websocket")
	done := make(chan struct{})
	go func() {
		defer close(done)
		handler.ServeHTTP(privateOriginTestUpgrade{ResponseRecorder: httptest.NewRecorder(), conn: edgeProxy}, request)
	}()
	edgeReader := bufio.NewReader(edge)
	response, err := http.ReadResponse(edgeReader, request)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusSwitchingProtocols || response.Header.Get(PrivateOriginNonceHeader) != "" {
		t.Fatal("lost WebSocket upgrade or forwarded private metadata")
	}
	fromEdge := []byte{0x89, 0x81, 0x01, 0x02, 0x03, 0x04, 'p' ^ 0x01}
	fromWorkload := []byte{0x8a, 0x01, 'p'}
	for _, direction := range []struct {
		input  io.Writer
		output io.Reader
		frame  []byte
	}{{edge, workload, fromEdge}, {workload, edgeReader, fromWorkload}} {
		if _, err := direction.input.Write(direction.frame); err != nil {
			t.Fatal(err)
		}
		observed := make([]byte, len(direction.frame))
		if _, err := io.ReadFull(direction.output, observed); err != nil ||
			string(observed) != string(direction.frame) {
			t.Fatalf("WebSocket bytes = %v, error = %v", observed, err)
		}
	}
	_ = edge.Close()
	<-done
}

func privateOriginFixture() PrivateOriginRoute {
	return PrivateOriginRoute{
		Token: [32]byte{1, 2, 3}, Revision: 3, Host: "app.gp.test", Path: "/app/*",
		ReleaseID: ids.New(ids.KindDeployment), ProxyDigest: strings.Repeat("ab", 32),
		Workload: netip.MustParseAddrPort("10.142.0.18:80"), Serving: true,
	}
}

func privateOriginTestHandler(route PrivateOriginRoute) privateOriginHandler {
	return privateOriginHandler{
		routes: privateOriginTestRoutes{route: route},
		bind:   netip.MustParseAddrPort("10.142.0.12:29081"),
	}
}

type privateOriginTestRoutes struct{ route PrivateOriginRoute }

func (routes privateOriginTestRoutes) LookupPrivateOrigin(
	context.Context,
	[32]byte,
	uint64,
) (PrivateOriginRoute, bool) {
	return routes.route, true
}

func privateOriginTestRequest(t *testing.T, route PrivateOriginRoute, method, path string) *http.Request {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), method, path, nil)
	request.Host = route.Host
	request.TLS = &tls.ConnectionState{Version: tls.VersionTLS13, VerifiedChains: [][]*x509.Certificate{{{}}}}
	request.Header.Set(PrivateOriginTokenHeader, hex.EncodeToString(route.Token[:]))
	request.Header.Set(PrivateOriginRevisionHeader, strconv.FormatUint(route.Revision, 10))
	return request
}

type privateOriginTestTransport func(*http.Request) (*http.Response, error)

func (roundTrip privateOriginTestTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return roundTrip(request)
}

type privateOriginTestUpgrade struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (upgrade privateOriginTestUpgrade) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return upgrade.conn, bufio.NewReadWriter(bufio.NewReader(upgrade.conn), bufio.NewWriter(upgrade.conn)), nil
}
