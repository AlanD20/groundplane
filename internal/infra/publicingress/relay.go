package publicingress

import (
	"context"
	"crypto/subtle"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RunRelay is the independent serving process. It has no Docker or
// Controller credentials, no mutation or control socket, and reads only the
// owned activation directory mounted read-only.
func RunRelay(ctx context.Context, listen netip.AddrPort, peer netip.Addr) error {
	return RunRelayWithEdgeOrigins(ctx, listen, peer, nil)
}

// RunRelayWithEdgeOrigins serves with a separately supplied trusted
// publication. Credentials and remote route authority are never read from a
// Caddy request or its configuration directory. A configured source provides
// the current immutable snapshot and may swap it without closing connections.
func RunRelayWithEdgeOrigins(
	ctx context.Context,
	listen netip.AddrPort,
	peer netip.Addr,
	origins func() *EdgeOriginBindings,
) error {
	root, err := os.OpenRoot(RelayStateRoot)
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer root.Close()
	source := &relaySource{root: root, listen: listen}
	return serveRelay(ctx, source, peer, origins)
}

func serveRelay(ctx context.Context, source *relaySource, peer netip.Addr,
	origins func() *EdgeOriginBindings,
) error {
	server := &http.Server{
		Handler: newRelay(source, peer, origins), ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout: 60 * time.Second, MaxHeaderBytes: 64 << 10,
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", source.listen.String())
	if err != nil {
		return errs.New(errs.KindStateConflict, "public ingress private relay cannot bind its exact address")
	}
	defer listener.Close()
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return errs.Wrap(errs.KindInternal, err)
	}
	return nil
}

type relaySource struct {
	root    *os.Root
	listen  netip.AddrPort
	traffic *privateEdgeTraffic
	mu      sync.Mutex
	file    os.FileInfo
	name    string
	routes  []relayRoute
}

type relayRoute struct {
	routeOrigin
	receipt Receipt
}

func (source *relaySource) read() []relayRoute {
	source.mu.Lock()
	defer source.mu.Unlock()
	name := stateFilename
	private := source.listen.Port() == ingressexecution.PrivateRelayPort
	fallback := source.routes
	if private {
		fallback = nil
	}
	info, err := source.root.Lstat(name)
	if !private && os.IsNotExist(err) && source.name != stateFilename {
		name = StartupFilename
		info, err = source.root.Lstat(name)
	}
	if err != nil {
		return fallback
	}
	if os.SameFile(info, source.file) && source.name == name {
		return source.routes
	}
	raw, _, err := (&stateDirectory{root: source.root}).read(name, maximumStateBytes)
	if err != nil || len(raw) == 0 {
		return fallback
	}
	files := []recordedConfig{{JSON: raw}}
	if name == stateFilename {
		state, err := jcs.Decode[activation](raw)
		if err != nil || !recordedConfigValid(state.Current) ||
			state.Candidate != nil && !recordedConfigValid(*state.Candidate) {
			return fallback
		}
		files = []recordedConfig{state.Current}
		if !private && state.Candidate != nil && !state.Restoring {
			files = append(files, *state.Candidate)
		}
	}
	allRoutes := make([]relayRoute, 0)
	for _, file := range files {
		routes, err := routeOrigins(file.JSON)
		if err != nil {
			return fallback
		}
		for _, route := range routes {
			if route.relay.Addr() != source.listen.Addr() {
				return fallback
			}
			if route.relay != source.listen {
				continue // The other managed relay serves this sealed transport.
			}
			allRoutes = append(allRoutes, relayRoute{routeOrigin: route, receipt: file.Receipt})
		}
	}
	source.routes, source.name, source.file = allRoutes, name, info
	return allRoutes
}

func newRelay(source *relaySource, peer netip.Addr, origins func() *EdgeOriginBindings) http.Handler {
	transport := &http.Transport{
		DialContext:     (&net.Dialer{Timeout: probeTimeout}).DialContext,
		IdleConnTimeout: 90 * time.Second, MaxIdleConns: 256,
		ResponseHeaderTimeout: 60 * time.Second, MaxResponseHeaderBytes: 64 << 10,
	}
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		remote, err := netip.ParseAddrPort(request.RemoteAddr)
		if err != nil || remote.Addr() != peer {
			http.NotFound(response, request)
			return
		}
		target, binding, complete, status := source.admit(request, origins)
		if status == http.StatusNotFound {
			http.NotFound(response, request)
			return
		}
		if status != 0 {
			http.Error(response, "Bad Gateway", status)
			return
		}
		if complete != nil {
			defer complete()
		}
		var upstream http.RoundTripper = transport
		privateOrigin := target.private
		if privateOrigin {
			upstream = edgeOriginTransport{binding: binding}
		}
		proxy := httputil.ReverseProxy{
			Transport: upstream,
			Rewrite: func(out *httputil.ProxyRequest) {
				if !privateOrigin {
					out.Out.URL.Scheme, out.Out.URL.Host = "http", target.dial.String()
				} else {
					stripPrivateOriginHeaders(out.Out.Header)
					stripPrivateOriginHeaders(out.Out.Trailer)
				}
				out.Out.Host = out.In.Host
				out.Out.Header.Del(ingressexecution.RelayOriginHeader)
				out.Out.Header.Del(ingressexecution.RelayProofHeader)
				out.Out.Header.Del(ingressexecution.PrivateRouteHeader)
				for _, name := range []string{"X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
					for _, value := range out.In.Header.Values(name) {
						out.Out.Header.Add(name, value)
					}
				}
			},
			ModifyResponse: func(response *http.Response) error {
				response.Header.Del(ingressexecution.RelayOriginHeader)
				response.Header.Del(ingressexecution.RelayProofHeader)
				response.Header.Del(ingressexecution.PrivateRouteHeader)
				if privateOrigin {
					stripPrivateOriginHeaders(response.Header)
					stripPrivateOriginHeaders(response.Trailer)
					if response.StatusCode != http.StatusSwitchingProtocols {
						response.Body = privateOriginResponseBody{ReadCloser: response.Body, response: response}
					}
				}
				return nil
			},
			ErrorHandler: func(response http.ResponseWriter, _ *http.Request, _ error) {
				http.Error(response, "Bad Gateway", http.StatusBadGateway)
			},
		}
		proxy.ServeHTTP(response, request)
	})
}

func relayTarget(request *http.Request, routes []relayRoute) (relayRoute, bool) {
	var none relayRoute
	path := request.URL.Path
	if request.Method == http.MethodConnect || request.URL.IsAbs() ||
		request.URL.Host != "" || request.URL.RawPath != "" || !strings.HasPrefix(path, "/") ||
		strings.ContainsAny(path, "%\\") || strings.Contains(path, "//") {
		return none, false
	}
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "." || segment == ".." {
			return none, false
		}
	}
	host := strings.ToLower(request.Host)
	if withoutPort, port, err := net.SplitHostPort(host); err == nil {
		if port != strconv.Itoa(443) {
			return none, false
		}
		host = withoutPort
	}
	addresses := request.Header.Values(ingressexecution.RelayOriginHeader)
	proofs := request.Header.Values(ingressexecution.RelayProofHeader)
	keys := request.Header.Values(ingressexecution.PrivateRouteHeader)
	for _, route := range routes {
		if route.host != host || !matchesPath(route.path, path) {
			continue
		}
		if route.private {
			if len(keys) == 1 && len(keys[0]) == 64 &&
				subtle.ConstantTimeCompare([]byte(route.routeKey), []byte(keys[0])) == 1 {
				return route, true
			}
			continue
		}
		if len(addresses) == 1 && len(proofs) == 1 && len(proofs[0]) == 64 && route.dial.String() == addresses[0] &&
			subtle.ConstantTimeCompare([]byte(route.proof), []byte(proofs[0])) == 1 {
			return route, true
		}
	}
	return none, false
}
