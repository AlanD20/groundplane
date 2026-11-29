package publicingress

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	PrivateOriginTokenHeader    = "X-Groundplane-Private-Publication"
	PrivateOriginRevisionHeader = "X-Groundplane-Private-Revision"
	PrivateOriginNonceHeader    = "X-Groundplane-Private-Nonce"
	PrivateOriginChallengePath  = "/.groundplane/private-origin/probe"
)

// PrivateOriginRoute is an approved immutable origin entry. A preparation-only
// entry can answer a challenge without serving application requests.
type PrivateOriginRoute = ingressexecution.PrivateOriginRoute

// PrivateOriginRoutes reads the owned journal keyed by opaque publication and
// exact revision. It supplies a trusted socket without taking request addresses.
type PrivateOriginRoutes interface {
	LookupPrivateOrigin(context.Context, [32]byte, uint64) (PrivateOriginRoute, bool)
}

// PrivateOriginProof binds an authenticated reachability challenge to the
// captured publication. It does not attest a running workload's identity.
type PrivateOriginProof struct {
	Nonce       string         `json:"nonce"`
	Revision    uint64         `json:"revision"`
	Host        string         `json:"host"`
	Path        string         `json:"path"`
	ReleaseID   string         `json:"release_id"`
	ProxyDigest string         `json:"proxy_digest"`
	Workload    netip.AddrPort `json:"workload"`
}

// RunPrivateOrigin serves application traffic independently of the Controller
// and Agent process. Every request arrives through the fixed mTLS listener.
func RunPrivateOrigin(ctx context.Context, bind netip.AddrPort, certificate tls.Certificate,
	roots *x509.CertPool, peer PrivateRelayPeer, routes PrivateOriginRoutes,
) error {
	if routes == nil {
		return errs.New(errs.KindValidationFailed, "private origin requires an approved route source")
	}
	listener, err := ListenPrivateRelay(ctx, bind, certificate, roots, peer)
	if err != nil {
		return err
	}
	defer listener.Close()
	transport := &http.Transport{
		DialContext:     (&net.Dialer{Timeout: probeTimeout}).DialContext,
		IdleConnTimeout: 90 * time.Second, MaxIdleConns: 256,
		ResponseHeaderTimeout: 60 * time.Second, MaxResponseHeaderBytes: 64 << 10,
	}
	defer transport.CloseIdleConnections()
	server := &http.Server{
		Handler:           privateOriginHandler{routes: routes, bind: bind, transport: transport, probe: probeTCP},
		ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 64 << 10,
	}
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return errs.Wrap(errs.KindInternal, err)
	}
	return nil
}

type privateOriginHandler struct {
	routes    PrivateOriginRoutes
	bind      netip.AddrPort
	transport http.RoundTripper
	probe     func(context.Context, netip.AddrPort) error
}

func (handler privateOriginHandler) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	if strings.EqualFold(request.URL.Path, privateOriginReadinessPath) {
		servePrivateOriginReadiness(response, request)
		return
	}
	route, ok := handler.authorize(request)
	if !ok {
		http.NotFound(response, request)
		return
	}
	if strings.EqualFold(request.URL.Path, PrivateOriginChallengePath) {
		handler.challenge(response, request, route)
		return
	}
	upgrades := request.Header.Values("Upgrade")
	if !route.Serving || !matchesPath(route.Path, request.URL.Path) ||
		len(upgrades) > 1 || len(upgrades) == 1 && !strings.EqualFold(upgrades[0], "websocket") {
		http.NotFound(response, request)
		return
	}
	proxy := httputil.ReverseProxy{
		Transport: handler.transport,
		Rewrite: func(out *httputil.ProxyRequest) {
			out.Out.URL.Scheme, out.Out.URL.Host = "http", route.Workload.String()
			out.Out.Host = out.In.Host
			stripPrivateOriginHeaders(out.Out.Header)
			stripPrivateOriginHeaders(out.Out.Trailer)
			for _, name := range []string{"X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
				for _, value := range out.In.Header.Values(name) {
					out.Out.Header.Add(name, value)
				}
			}
		},
		ModifyResponse: func(response *http.Response) error {
			stripPrivateOriginHeaders(response.Header)
			stripPrivateOriginHeaders(response.Trailer)
			if response.StatusCode != http.StatusSwitchingProtocols {
				response.Body = privateOriginResponseBody{ReadCloser: response.Body, response: response}
			}
			return nil
		},
		ErrorHandler: func(response http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(response, "Bad Gateway", http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(response, request)
}

func (handler privateOriginHandler) authorize(request *http.Request) (PrivateOriginRoute, bool) {
	var empty PrivateOriginRoute
	if !validPrivateOriginRequest(request) || request.Method == http.MethodConnect {
		return empty, false
	}
	token, validToken := privateOriginHexHeader(request.Header, PrivateOriginTokenHeader)
	revisions := request.Header.Values(PrivateOriginRevisionHeader)
	if !validToken || len(revisions) != 1 {
		return empty, false
	}
	revision, err := strconv.ParseUint(revisions[0], 10, 64)
	if err != nil || revision == 0 || strconv.FormatUint(revision, 10) != revisions[0] {
		return empty, false
	}
	route, exists := handler.routes.LookupPrivateOrigin(request.Context(), token, revision)
	if !exists || route.Revision != revision || subtle.ConstantTimeCompare(route.Token[:], token[:]) != 1 ||
		!validHostname(route.Host) || route.Host != privateOriginHost(request.Host) ||
		!validPrivateOriginPath(strings.TrimSuffix(route.Path, "*")) ||
		ids.Validate(ids.KindDeployment, route.ReleaseID) != nil || !validRuntimeID(route.ProxyDigest) ||
		!validPrivateOrigin(route.Workload) || route.Workload == handler.bind {
		return empty, false
	}
	return route, true
}

func validPrivateOriginRequest(request *http.Request) bool {
	return request.TLS != nil && request.TLS.Version == tls.VersionTLS13 && len(request.TLS.VerifiedChains) != 0 &&
		!request.URL.IsAbs() && request.URL.Host == "" && request.URL.User == nil && request.URL.Opaque == "" &&
		request.URL.RawPath == "" && request.URL.EscapedPath() == request.URL.Path && validPrivateOriginPath(request.URL.Path)
}

func (handler privateOriginHandler) challenge(
	response http.ResponseWriter,
	request *http.Request,
	route PrivateOriginRoute,
) {
	nonce, validNonce := privateOriginHexHeader(request.Header, PrivateOriginNonceHeader)
	if !validNonce || request.Method != http.MethodPost || request.URL.Path != PrivateOriginChallengePath ||
		request.URL.RawQuery != "" || request.URL.ForceQuery || request.ContentLength != 0 ||
		len(request.TransferEncoding) != 0 || request.Header.Get("Upgrade") != "" {
		http.NotFound(response, request)
		return
	}
	if err := handler.probe(request.Context(), route.Workload); err != nil {
		http.Error(response, "Bad Gateway", http.StatusBadGateway)
		return
	}
	result := PrivateOriginProof{
		Nonce: hex.EncodeToString(nonce[:]), Revision: route.Revision, Host: route.Host,
		Path: route.Path, ReleaseID: route.ReleaseID, ProxyDigest: route.ProxyDigest, Workload: route.Workload,
	}
	response.Header().Set("Content-Type", "application/json")
	response.Header().Set("Cache-Control", "no-store")
	// The proof contains only bounded validated values. A client that has already
	// disconnected cannot receive it and has no side effect to recover.
	_ = json.NewEncoder(response).Encode(result)
}

func privateOriginHexHeader(headers http.Header, name string) ([32]byte, bool) {
	var value [32]byte
	values := headers.Values(name)
	if len(values) != 1 || !validRuntimeID(values[0]) {
		return value, false
	}
	_, err := hex.Decode(value[:], []byte(values[0]))
	return value, err == nil && value != [32]byte{}
}

func privateOriginHost(raw string) string {
	return strings.ToLower(strings.TrimSuffix(raw, ":443"))
}

func validPrivateOriginPath(path string) bool {
	if len(path) > 2048 || !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "%\\*?#\r\n") ||
		strings.Contains(path, "//") {
		return false
	}
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

func stripPrivateOriginHeaders(headers http.Header) {
	for name := range headers {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-groundplane-private-") || strings.HasPrefix(lower, "x-groundplane-relay-") {
			delete(headers, name)
		}
	}
}

type privateOriginResponseBody struct {
	io.ReadCloser
	response *http.Response
}

func (body privateOriginResponseBody) Read(buffer []byte) (int, error) {
	count, err := body.ReadCloser.Read(buffer)
	if errors.Is(err, io.EOF) {
		stripPrivateOriginHeaders(body.response.Trailer)
	}
	return count, err
}
