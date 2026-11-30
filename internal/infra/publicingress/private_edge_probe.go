package publicingress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"golang.org/x/sync/errgroup"
)

const PrivateEdgeProbeDirectory = "/run/groundplane-private-edge"
const PrivateEdgeProbeArgument = "public-ingress-private-edge-probe"
const privateEdgeProbeSocket = PrivateEdgeProbeDirectory + "/observe.sock"
const maxPrivateEdgeProbe = 512 << 10
const privateEdgeProbeTimeout = 25 * time.Second

type privateEdgeProbeTarget struct {
	Host     string `json:"host"`
	Path     string `json:"path"`
	RouteKey string `json:"route_key"`
}

type privateEdgeProbeRequest struct {
	Capture      Receipt                                  `json:"capture"`
	Nonce        [32]byte                                 `json:"nonce"`
	Targets      []privateEdgeProbeTarget                 `json:"targets"`
	Prepared     bool                                     `json:"prepared,omitempty"`
	Drain        *privateEdgeDrainProbe                   `json:"drain,omitempty"`
	RestoreDrain *ingressexecution.RestoredCandidateDrain `json:"restore_drain,omitempty"`
	Manifest     *ingressexecution.PrivateEdgeObservation `json:"manifest,omitempty"`
}

type privateEdgeProbeResult struct {
	Capture      Receipt                                  `json:"capture"`
	Nonce        [32]byte                                 `json:"nonce"`
	Process      [16]byte                                 `json:"process"`
	Drain        *privateEdgeDrainResult                  `json:"drain,omitempty"`
	RestoreDrain *privateEdgeRestoreDrainResult           `json:"restore_drain,omitempty"`
	Manifest     *ingressexecution.PrivateEdgeObservation `json:"manifest,omitempty"`
}

func (request privateEdgeProbeRequest) validate() error {
	if !ingressexecution.Receipt(request.Capture).Valid() || request.Nonce == [32]byte{} ||
		len(request.Targets) == 0 || len(request.Targets) > maxPrivateOriginRoutes {
		return conflict("private edge observation requires an exact publication and targets")
	}
	seen := make(map[privateEdgeProbeTarget]bool, len(request.Targets))
	for _, target := range request.Targets {
		if seen[target] || !target.valid() {
			return conflict("private edge observation targets are invalid")
		}
		seen[target] = true
	}
	if request.Manifest != nil && (request.Prepared || request.Drain != nil || request.RestoreDrain != nil ||
		len(request.Targets) != 1 || request.Manifest.Generation == 0 || !request.Manifest.Valid()) {
		return conflict("private edge manifest observation requires one exact live Route")
	}
	if request.RestoreDrain != nil && !validRestoreDrain(request, *request.RestoreDrain) {
		return conflict(
			"private edge restoration drain requires the exact incumbent, candidate, and process",
		)
	}
	if request.Drain != nil {
		if !request.Drain.validFor(request.Capture, request.Prepared) {
			return conflict("private edge drain requires an exact predecessor and process")
		}
		replacement := false
		for _, target := range request.Targets {
			replacement = replacement ||
				target == request.Drain.Target
		}
		if !replacement {
			return conflict("private edge drain requires observation of the replacement route")
		}
	}
	return nil
}

func (target privateEdgeProbeTarget) valid() bool {
	return validHostname(target.Host) &&
		validPrivateOriginPath(strings.TrimSuffix(target.Path, "*")) &&
		validRuntimeID(target.RouteKey)
}

func privateEdgeObservation(source *relaySource, origins func() *EdgeOriginBindings,
	snapshotAt func(ingressexecution.PrivateEdgeObservation) *EdgeOriginBindings,
) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/observe" ||
			request.URL.RawQuery != "" {
			http.NotFound(response, request)
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(response, request.Body, maxPrivateEdgeProbe))
		if err != nil {
			http.Error(response, "Invalid observation", http.StatusBadRequest)
			return
		}
		defer clear(raw)
		probe, err := jcs.Decode[privateEdgeProbeRequest](raw)
		if err != nil || probe.validate() != nil {
			http.Error(response, "Invalid observation", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(request.Context(), privateEdgeProbeTimeout)
		defer cancel()
		read := origins
		expectedManifest := probe.Manifest
		if probe.Drain != nil {
			expectedManifest = &probe.Drain.Manifest
		} else if probe.RestoreDrain != nil {
			expectedManifest = &probe.RestoreDrain.Manifest
		}
		if expectedManifest != nil {
			if snapshotAt == nil {
				http.Error(response, "Private publication unavailable", http.StatusConflict)
				return
			}
			read = func() *EdgeOriginBindings { return snapshotAt(*expectedManifest) }
		}
		bindings := read()
		if err := runPrivateEdgeObservation(ctx, source, read, bindings, probe); err != nil {
			http.Error(response, "Private publication unavailable", http.StatusConflict)
			return
		}
		observation := privateEdgeProbeResult{
			Capture: probe.Capture,
			Nonce:   probe.Nonce,
			Process: source.traffic.process,
		}
		exactSnapshot := func() *EdgeOriginBindings {
			if read() != bindings {
				return nil
			}
			return bindings
		}
		if probe.Drain != nil {
			drain, err := source.observeDrainingRelease(probe.Capture, *probe.Drain, exactSnapshot)
			if err != nil {
				http.Error(response, "Private drain unavailable", http.StatusConflict)
				return
			}
			observation.Drain = &drain
		} else if probe.RestoreDrain != nil {
			drain, err := source.observeRestoredCandidateDrain(*probe.RestoreDrain, exactSnapshot)
			if err != nil {
				http.Error(response, "Private restoration drain unavailable", http.StatusConflict)
				return
			}
			observation.RestoreDrain = &drain
		} else if probe.Manifest != nil {
			if err := source.verifyHeldPrivateEdgeManifest(probe.Capture, probe.Targets[0], exactSnapshot); err != nil {
				http.Error(response, "Private manifest unavailable", http.StatusConflict)
				return
			}
			observation.Manifest = probe.Manifest
		}
		result, err := encodePrivateEdgeProbe(observation)
		if err != nil {
			http.Error(response, "Observation failed", http.StatusInternalServerError)
			return
		}
		response.Header().Set("Content-Type", "application/json")
		response.Header().Set("Cache-Control", "no-store")
		_, _ = response.Write(result)
	})
}

func runPrivateEdgeObservation(
	ctx context.Context,
	source *relaySource,
	origins func() *EdgeOriginBindings,
	bindings *EdgeOriginBindings,
	probe privateEdgeProbeRequest,
) error {
	if bindings == nil {
		return conflict("private edge has no approved publication manifest")
	}
	var routes []relayRoute
	if !probe.Prepared {
		routes = source.read()
	}
	selected := make([]EdgeOriginBinding, 0, len(probe.Targets))
	for _, target := range probe.Targets {
		binding, err := selectPrivateEdgeTarget(
			probe.Capture,
			target,
			routes,
			bindings,
			probe.Prepared,
		)
		if err != nil {
			return err
		}
		selected = append(selected, binding)
	}
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(probeParallelism)
	for _, binding := range selected {
		group.Go(func() error {
			_, err := binding.Client.Probe(ctx, binding.Origin)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if origins() != bindings {
		return conflict("private edge publication changed during observation")
	}
	if probe.Prepared {
		return nil
	}
	routes = source.read()
	for _, target := range probe.Targets {
		if _, err := selectPrivateEdgeTarget(
			probe.Capture,
			target,
			routes,
			bindings,
			false,
		); err != nil {
			return err
		}
	}
	return nil
}

func selectPrivateEdgeTarget(capture Receipt, target privateEdgeProbeTarget, routes []relayRoute,
	bindings *EdgeOriginBindings, prepared bool,
) (EdgeOriginBinding, error) {
	if prepared {
		route := relayRoute{
			receipt: capture,
			routeOrigin: routeOrigin{private: true, host: target.Host,
				path: target.Path, routeKey: target.RouteKey},
		}
		if binding, found := bindings.lookup(
			route,
		); found && binding.Origin.Serving &&
			binding.Client != nil {
			return binding, nil
		}
		return EdgeOriginBinding{}, conflict(
			"private edge has no prepared binding for the captured route",
		)
	}
	for _, route := range routes {
		if route.private && route.receipt == capture && route.host == target.Host &&
			route.path == target.Path &&
			route.routeKey == target.RouteKey {
			binding, found := bindings.lookup(route)
			if found && binding.Origin.Serving && binding.Client != nil {
				return binding, nil
			}
		}
	}
	return EdgeOriginBinding{}, conflict(
		"private edge has no exact serving binding for the captured route",
	)
}

func servePrivateEdgeObservation(
	ctx context.Context,
	handler http.Handler,
) error {
	if info, err := os.Lstat(
		PrivateEdgeProbeDirectory,
	); err != nil || !info.IsDir() ||
		info.Mode().Perm() != 0o700 {
		return conflict("private edge observation requires its private runtime directory")
	}
	address := &net.UnixAddr{Name: privateEdgeProbeSocket, Net: "unix"}
	listener, err := net.ListenUnix("unix", address)
	if err != nil {
		return conflict("private edge could not bind its observation socket")
	}
	defer listener.Close()
	if err := os.Chmod(privateEdgeProbeSocket, 0o600); err != nil {
		return conflict("private edge could not restrict its observation socket")
	}
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       3 * time.Second,
		WriteTimeout:      privateEdgeProbeTimeout + 5*time.Second,
		MaxHeaderBytes:    4096,
	}
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return conflict("private edge observation socket failed")
	}
	return nil
}

// RunPrivateEdgeProbe sends one bounded request to the live process in the
// same container. Credentials and origin sockets never enter the request.
func RunPrivateEdgeProbe(ctx context.Context, input io.Reader, output io.Writer) error {
	raw, err := io.ReadAll(io.LimitReader(input, maxPrivateEdgeProbe+1))
	if err != nil || len(raw) > maxPrivateEdgeProbe {
		return conflict("private edge observation request exceeds its bound")
	}
	defer clear(raw)
	probe, err := jcs.Decode[privateEdgeProbeRequest](raw)
	if err != nil || probe.validate() != nil {
		return conflict("private edge observation request is invalid")
	}
	actual, err := callPrivateEdgeObservation(
		ctx,
		"/observe",
		raw,
		probe.Prepared,
		privateEdgeProbeTimeout+5*time.Second,
	)
	if err != nil || !validPrivateEdgeProbeResult(probe, actual) {
		return conflict("private edge observation differs from the captured publication")
	}
	_, err = output.Write(actual)
	return err
}

func callPrivateEdgeObservation(ctx context.Context, path string, raw []byte, waitForSocket bool,
	timeout time.Duration,
) ([]byte, error) {
	transport := &http.Transport{DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			if !waitForSocket {
				return (&net.Dialer{}).DialContext(ctx, "unix", privateEdgeProbeSocket)
			}
			startup, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			for {
				connection, err := (&net.Dialer{}).DialContext(
					startup,
					"unix",
					privateEdgeProbeSocket,
				)
				if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ECONNREFUSED) {
					return connection, err
				}
				select {
				case <-startup.Done():
					return nil, startup.Err()
				case <-ticker.C:
				}
			}
		}}
	bounded, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(
		bounded,
		http.MethodPost,
		"http://private-edge"+path,
		bytes.NewReader(raw),
	)
	if err != nil {
		return nil, err
	}
	response, err := transport.RoundTrip(request)
	if err != nil {
		return nil, conflict("private edge observation process is unavailable")
	}
	defer response.Body.Close()
	actual, err := io.ReadAll(io.LimitReader(response.Body, 4097))
	if err != nil || len(actual) > 4096 || response.StatusCode != http.StatusOK {
		return nil, conflict("private edge observation failed")
	}
	return actual, nil
}

func validPrivateEdgeProbeResult(probe privateEdgeProbeRequest, actual []byte) bool {
	result, err := jcs.Decode[privateEdgeProbeResult](actual)
	return err == nil && matchesPrivateEdgeProbeResult(probe, result)
}

func matchesPrivateEdgeProbeResult(
	probe privateEdgeProbeRequest,
	result privateEdgeProbeResult,
) bool {
	if result.Capture != probe.Capture || result.Nonce != probe.Nonce ||
		result.Process == [16]byte{} {
		return false
	}
	if probe.Manifest != nil || result.Manifest != nil {
		return probe.Manifest != nil && result.Manifest != nil && *probe.Manifest == *result.Manifest &&
			result.Drain == nil && result.RestoreDrain == nil
	}
	if probe.RestoreDrain != nil {
		return result.Drain == nil && result.RestoreDrain != nil &&
			result.Process == probe.RestoreDrain.Process &&
			result.RestoreDrain.Witness == *probe.RestoreDrain
	}
	if probe.Drain == nil {
		return result.Drain == nil && result.RestoreDrain == nil
	}
	return result.RestoreDrain == nil && result.Drain != nil && result.Process == probe.Drain.Process &&
		result.Drain.Predecessor == probe.Drain.Predecessor &&
		result.Drain.ReleaseID == probe.Drain.ReleaseID &&
		result.Drain.Manifest == probe.Drain.Manifest
}

func encodePrivateEdgeProbe[T privateEdgeProbeRequest | privateEdgeProbeResult](
	value T,
) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return jcs.Canonicalize(raw)
}
