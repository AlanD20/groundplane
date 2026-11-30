package publicingressoperator

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/controller/publicingress"
)

func TestControllerPortsOnlyProbeReviewedActivePublicBindings(t *testing.T) {
	active := netip.MustParseAddr("2001:4860:4860::8844")
	private := netip.MustParseAddr("10.0.0.10")
	newBind := netip.MustParseAddr("8.8.4.4")
	review := publicingress.Preview{
		Desired:         publicingress.Desired{Addresses: []netip.Addr{active, private, newBind}},
		ActiveAddresses: []netip.Addr{active, private},
	}
	var calls atomic.Int32
	checks := controllerPortChecks(
		t.Context(),
		review,
		func(ctx context.Context, network, address string) (net.Conn, error) {
			calls.Add(1)
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > controllerPortTimeout {
				t.Error("port check is missing its review deadline")
			}
			switch {
			case network != "tcp":
				t.Errorf("unexpected network %s", network)
			case address == netip.AddrPortFrom(active, 80).String():
				conn, peer := net.Pipe()
				_ = peer.Close()
				return conn, nil
			case address != netip.AddrPortFrom(active, 443).String():
				t.Errorf("unexpected target %s", address)
			}
			return nil, errors.New("private connection failure details")
		},
	)
	if calls.Load() != 2 || len(checks) != 3 || checks[0].Status != "warning" ||
		!strings.Contains(checks[0].Message, "TCP 443") || strings.Contains(checks[0].Message, "private connection") {
		t.Fatalf("got %d probes and checks %+v", calls.Load(), checks)
	}
	if checks[1].Status != "not_checked" || !strings.Contains(checks[1].Message, "forwarding address") ||
		checks[2].Status != "not_checked" || !strings.Contains(checks[2].Message, "Apply") {
		t.Fatalf("unexpected results for indirect and inactive bindings: %+v", checks[1:])
	}
}
