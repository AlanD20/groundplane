package publicingress

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestPrivateOriginReadinessRequiresExactNeutralRequest(t *testing.T) {
	const nonce = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
	for _, variant := range []string{"valid", "unauthenticated", "unverified", "GET", "body", "chunked",
		"nonce missing", "nonce duplicated", "wrong encoding", "encoded path", "uppercase path", "query", "token", "revision"} {
		t.Run(variant, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, privateOriginReadinessPath, nil)
			request.TLS = &tls.ConnectionState{Version: tls.VersionTLS13, VerifiedChains: [][]*x509.Certificate{{{}}}}
			request.Header.Set(PrivateOriginNonceHeader, nonce)
			switch variant {
			case "unauthenticated":
				request.TLS = nil
			case "unverified":
				request.TLS.VerifiedChains = nil
			case "GET":
				request.Method = http.MethodGet
			case "body":
				request.Body = io.NopCloser(strings.NewReader("unexpected"))
			case "chunked":
				request.TransferEncoding = []string{"chunked"}
			case "nonce missing":
				request.Header.Del(PrivateOriginNonceHeader)
			case "nonce duplicated":
				request.Header.Add(PrivateOriginNonceHeader, nonce)
			case "wrong encoding":
				request.Header.Set(PrivateOriginNonceHeader, strings.ToUpper(nonce))
			case "encoded path":
				request.URL.RawPath = "/.groundplane/private-origin/%72eadiness"
			case "uppercase path":
				request.URL.Path = strings.ToUpper(privateOriginReadinessPath)
			case "query":
				request.URL.RawQuery = "destination=10.90.0.4:8080"
			case "token":
				request.Header.Set(PrivateOriginTokenHeader, strings.Repeat("3", 64))
			case "revision":
				request.Header.Set(PrivateOriginRevisionHeader, "1")
			}
			// No application proxy, route journal or workload probe exists here.
			response := httptest.NewRecorder()
			(privateOriginHandler{}).ServeHTTP(response, request)
			if variant == "valid" {
				if response.Code != http.StatusOK || response.Body.String() != nonce ||
					response.Header().Get("Cache-Control") != "no-store" {
					t.Fatal("verified neutral request was not echoed exactly")
				}
			} else if response.Code != http.StatusNotFound || strings.Contains(response.Body.String(), nonce) {
				t.Fatal("invalid readiness request received a proof")
			}
		})
	}
}

func TestPrivateOriginProbeReadinessRejectsReplayAndUsesFreshConnections(t *testing.T) {
	client, err := NewPrivateOriginClient(&PrivateRelayDialer{destination: netip.MustParseAddrPort("10.93.0.2:29081")})
	if err != nil {
		t.Fatal(err)
	}
	var earlierNonce string
	seen := make(chan string, 1)
	for _, variant := range []string{"fresh", "replayed", "oversized", "fresh again"} {
		client.transport.DialTLSContext = func(_ context.Context, _ string, address string) (net.Conn, error) {
			if address != client.address {
				t.Error("readiness dial attempted a different origin")
			}
			local, remote := net.Pipe()
			deadline := time.Now().Add(2 * time.Second)
			_ = local.SetDeadline(deadline)
			_ = remote.SetDeadline(deadline)
			go func() {
				defer remote.Close()
				request, err := http.ReadRequest(bufio.NewReader(remote))
				if err != nil {
					t.Error(err)
					seen <- ""
					return
				}
				defer request.Body.Close()
				if request.Method != http.MethodPost || request.URL.RequestURI() != privateOriginReadinessPath ||
					request.Host != address || request.ContentLength != 0 ||
					len(
						request.Header.Values(PrivateOriginTokenHeader),
					)+len(
						request.Header.Values(PrivateOriginRevisionHeader),
					) != 0 {
					t.Error("readiness request contains route-bound or unexpected input")
				}
				nonce := request.Header.Get(PrivateOriginNonceHeader)
				if nonce == earlierNonce || len(nonce) != 64 {
					t.Error("readiness request reused nonce or failed its length bound")
				}
				echo := nonce
				switch variant {
				case "replayed":
					echo = earlierNonce
				case "oversized":
					echo += "0"
				}
				response := &http.Response{
					StatusCode:    http.StatusOK,
					ProtoMajor:    1,
					ProtoMinor:    1,
					ContentLength: int64(len(echo)),
					Body:          io.NopCloser(strings.NewReader(echo)),
					Close:         true,
				}
				_ = response.Write(remote)
				seen <- nonce
			}()
			return local, nil
		}
		err := client.ProbeReadiness(t.Context())
		wantSuccess := variant == "fresh" || variant == "fresh again"
		if (err == nil) != wantSuccess {
			t.Fatalf("%s readiness probe returned %v", variant, err)
		}
		select {
		case earlierNonce = <-seen:
		case <-time.After(2 * time.Second):
			t.Fatal("readiness probe never used the approved TLS dial path")
		}
	}
}
