package publicingress

import (
	"net/http"
	"strings"
	"sync"
)

// privateEdgeTraffic owns admission and completion in one private edge
// process. Release IDs cover traffic admitted by earlier Caddy revisions and
// through other routes to the same Release.
type privateEdgeTraffic struct {
	mu      sync.Mutex
	active  map[string]uint64
	process [16]byte
}

// admit holds the traffic lock from reading route authority through counting
// the request. Completion belongs to the caller that runs the reverse proxy,
// including the lifetime of a hijacked WebSocket.
func (source *relaySource) admit(request *http.Request, origins func() *EdgeOriginBindings) (
	relayRoute, EdgeOriginBinding, func(), int,
) {
	traffic := source.traffic
	if traffic != nil {
		traffic.mu.Lock()
		defer traffic.mu.Unlock()
	}
	target, ok := relayTarget(request, source.read())
	if !ok {
		return relayRoute{}, EdgeOriginBinding{}, nil, http.StatusNotFound
	}
	if !target.private {
		return target, EdgeOriginBinding{}, nil, 0
	}
	if origins == nil || strings.EqualFold(request.URL.Path, PrivateOriginChallengePath) {
		return relayRoute{}, EdgeOriginBinding{}, nil, http.StatusBadGateway
	}
	binding, reserved := origins().lookup(target)
	if !reserved || !binding.Origin.Serving {
		return relayRoute{}, EdgeOriginBinding{}, nil, http.StatusBadGateway
	}
	if traffic == nil {
		return target, binding, nil, 0
	}
	if traffic.active == nil {
		traffic.active = make(map[string]uint64)
	}
	releaseID := binding.Origin.ReleaseID
	traffic.active[releaseID]++
	return target, binding, func() { traffic.complete(releaseID) }, 0
}

func (traffic *privateEdgeTraffic) complete(releaseID string) {
	traffic.mu.Lock()
	defer traffic.mu.Unlock()
	if traffic.active[releaseID] == 1 {
		delete(traffic.active, releaseID)
		return
	}
	traffic.active[releaseID]--
}
