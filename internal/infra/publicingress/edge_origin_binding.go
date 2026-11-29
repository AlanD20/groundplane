package publicingress

import (
	"net/http"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

// EdgeOriginBinding authorizes one exact public ingress capture to reach a
// private origin. RouteKey identifies the sealed Caddy route independently of
// its destination. Only the client can choose a socket.
type EdgeOriginBinding struct {
	Capture  Receipt
	RouteKey string
	Origin   PrivateOriginRoute
	Client   *PrivateOriginClient
}

type edgeOriginCapture struct {
	host, path string
	receipt    Receipt
	routeKey   string
}

// EdgeOriginBindings is an immutable view of trusted edge publication state.
type EdgeOriginBindings struct {
	bindings map[edgeOriginCapture]EdgeOriginBinding
}

func NewEdgeOriginBindings(bindings []EdgeOriginBinding) (*EdgeOriginBindings, error) {
	if len(bindings) > 2*maxPrivateOriginRoutes {
		return nil, conflict("edge origin binding count exceeds its bound")
	}
	set := &EdgeOriginBindings{
		bindings: make(map[edgeOriginCapture]EdgeOriginBinding, len(bindings)),
	}
	for _, binding := range bindings {
		if !ingressexecution.Receipt(binding.Capture).Valid() || !validRuntimeID(binding.RouteKey) ||
			binding.Client == nil || binding.Client.transport == nil {
			return nil, conflict("edge origin binding is invalid")
		}
		if _, err := privateOriginManifestRoutes(PrivateOriginManifest{
			Generation: 1, Routes: []PrivateOriginRoute{binding.Origin},
		}); err != nil {
			return nil, err
		}
		capture := edgeOriginCapture{
			host: binding.Origin.Host, path: binding.Origin.Path, receipt: binding.Capture, routeKey: binding.RouteKey,
		}
		if _, duplicate := set.bindings[capture]; duplicate {
			return nil, conflict("edge origin binding repeats the same public capture")
		}
		set.bindings[capture] = binding
	}
	return set, nil
}

func (bindings *EdgeOriginBindings) lookup(route relayRoute) (EdgeOriginBinding, bool) {
	if bindings == nil {
		return EdgeOriginBinding{}, false
	}
	binding, found := bindings.bindings[edgeOriginCapture{
		host: route.host, path: route.path, receipt: route.receipt, routeKey: route.routeKey,
	}]
	return binding, found
}

type edgeOriginTransport struct {
	binding EdgeOriginBinding
}

func (transport edgeOriginTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport.binding.Client.Forward(request, transport.binding.Origin)
}
