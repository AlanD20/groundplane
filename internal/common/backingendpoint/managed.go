package backingendpoint

import (
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RenderManagedProxy describes one published generation of the private TCP
// endpoint. The caller supplies the address of the exact selected database
// runtime on its dedicated upstream network and proves its write authority.
func RenderManagedProxy(releaseID string, generation uint64, port uint16, upstream netip.Addr) ([]byte, error) {
	if !upstream.Is4() || !upstream.IsPrivate() {
		return nil, errs.New(errs.KindValidationFailed, "managed backing endpoint requires a private IPv4 upstream")
	}
	return serviceproxy.Render(serviceproxy.Configuration{
		Implementation: serviceproxy.Envoy,
		ReleaseID:      releaseID,
		Generation:     generation,
		Ports:          []serviceproxy.Port{{Number: port, Protocol: serviceproxy.TCP}},
		Upstreams:      []string{upstream.String()},
	})
}
