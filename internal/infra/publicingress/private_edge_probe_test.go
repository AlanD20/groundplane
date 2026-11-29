package publicingress

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestPrivateEdgeObservesOnlyCurrentPublication(t *testing.T) {
	origin := privateOriginFixture()
	origin.Serving = true
	publication := Receipt{
		RuntimeID: strings.Repeat("a", 64),
		Revision:  4,
		Digest:    "sha256:" + strings.Repeat("b", 64),
	}
	selector := privateEdgeProbeTarget{Host: origin.Host, Path: origin.Path,
		RouteKey: strings.Repeat("c", 64)}
	published := relayRoute{
		receipt: publication,
		routeOrigin: routeOrigin{host: origin.Host, path: origin.Path,
			routeKey: selector.RouteKey, private: true},
	}
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	approved := "10.91.0.20:8443"
	seen := make(chan struct{}, 4)
	transport := &http.Transport{DisableKeepAlives: true,
		DialTLSContext: func(_ context.Context, _, address string) (net.Conn, error) {
			if address != approved {
				return nil, conflict("test observed another origin address")
			}
			client, server := net.Pipe()
			go func() {
				defer server.Close()
				request, err := http.ReadRequest(bufio.NewReader(server))
				if err != nil {
					return
				}
				defer request.Body.Close()
				if request.URL.Path != PrivateOriginChallengePath || request.Host != origin.Host {
					return
				}
				proof := PrivateOriginProof{
					Nonce:       request.Header.Get(PrivateOriginNonceHeader),
					Host:        origin.Host,
					Path:        origin.Path,
					Revision:    origin.Revision,
					ReleaseID:   origin.ReleaseID,
					ProxyDigest: origin.ProxyDigest,
					Workload:    origin.Workload,
				}
				raw, err := json.Marshal(proof)
				if err != nil {
					return
				}
				seen <- struct{}{}
				response := &http.Response{StatusCode: http.StatusOK, ProtoMajor: 1, ProtoMinor: 1,
					ContentLength: int64(len(raw)), Body: io.NopCloser(bytes.NewReader(raw))}
				_ = response.Write(server)
			}()
			return client, nil
		},
	}
	defer transport.CloseIdleConnections()
	bindings, err := NewEdgeOriginBindings(
		[]EdgeOriginBinding{
			{
				Capture:  publication,
				RouteKey: selector.RouteKey,
				Origin:   origin,
				Client:   &PrivateOriginClient{address: approved, transport: transport},
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := NewEdgeOriginBindings(nil)
	if err != nil {
		t.Fatal(err)
	}
	exact := privateEdgeProbeRequest{
		Capture: publication,
		Nonce:   [32]byte{1},
		Targets: []privateEdgeProbeTarget{selector},
	}
	for _, check := range []struct {
		name     string
		change   func(*privateEdgeProbeRequest)
		swap     bool
		dial     bool
		status   int
		unloaded bool
	}{
		{"exact", nil, false, true, http.StatusOK, false},
		{"other revision", func(p *privateEdgeProbeRequest) { p.Capture.Revision++ }, false, false, http.StatusConflict, false},
		{"other route key", func(p *privateEdgeProbeRequest) { p.Targets[0].RouteKey = strings.Repeat("d", 64) }, false, false, http.StatusConflict, false},
		{"withdrawn during probe", nil, true, true, http.StatusConflict, false},
		{"candidate before reload", func(p *privateEdgeProbeRequest) { p.Prepared = true }, false, true, http.StatusOK, true},
		{"unloaded candidate cannot prove serving", nil, false, false, http.StatusConflict, true},
	} {
		t.Run(check.name, func(t *testing.T) {
			request := exact
			request.Targets = append([]privateEdgeProbeTarget(nil), exact.Targets...)
			if check.change != nil {
				check.change(&request)
			}
			raw, err := encodePrivateEdgeProbe(request)
			if err != nil {
				t.Fatal(err)
			}
			read := false
			source := &relaySource{root: root, routes: []relayRoute{published},
				traffic: &privateEdgeTraffic{process: [16]byte{1}}}
			if check.unloaded {
				source.routes = nil
			}
			handler := privateEdgeObservation(source, func() *EdgeOriginBindings {
				if read && check.swap {
					return empty
				}
				read = true
				return bindings
			}, nil)
			response := httptest.NewRecorder()
			handler.ServeHTTP(
				response,
				httptest.NewRequest(http.MethodPost, "/observe", bytes.NewReader(raw)),
			)
			if response.Code != check.status {
				t.Fatalf("observation status = %d, want %d", response.Code, check.status)
			}
			if check.status == http.StatusOK &&
				!validPrivateEdgeProbeResult(request, response.Body.Bytes()) {
				t.Fatal("observation did not return the exact receipt and caller nonce")
			}
			if (len(seen) != 0) != check.dial {
				t.Fatal("operation did not honor the exact origin dial authorization")
			}
			if check.dial {
				<-seen
			}
		})
	}
}
