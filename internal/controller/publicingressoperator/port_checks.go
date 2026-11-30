package publicingressoperator

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/AlanD20/groundplane/internal/common/edgeconnectioncheck"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/pkg/api"
)

const controllerPortTimeout = 2 * time.Second

func controllerPortChecks(
	ctx context.Context, review publicingress.Preview, dial func(context.Context, string, string) (net.Conn, error),
) []api.PublicIngressCheck {
	ctx, cancel := context.WithTimeout(ctx, controllerPortTimeout)
	defer cancel()
	checks := make([]api.PublicIngressCheck, len(review.Desired.Addresses))
	var probes sync.WaitGroup
	for i, address := range review.Desired.Addresses {
		check := &checks[i]
		check.Scope = "Controller TCP · " + address.String()
		check.Status = "not_checked"
		switch {
		case !edgeconnectioncheck.PublicAddress(address):
			check.Message = "Test inbound TCP 80 and 443 from outside the Host using its public forwarding address."
		case !slices.Contains(review.ActiveAddresses, address):
			check.Message = "Apply to start this listener, then check inbound TCP 80 and 443 from outside the Host."
		default:
			probes.Go(func() { check.Status, check.Message = checkControllerPorts(ctx, address, dial) })
		}
	}
	probes.Wait()
	return checks
}

func checkControllerPorts(
	ctx context.Context, address netip.Addr, dial func(context.Context, string, string) (net.Conn, error),
) (status, message string) {
	var results [2]error
	var probes sync.WaitGroup
	ports := [2]uint16{80, 443}
	for index, port := range ports {
		probes.Go(func() {
			conn, err := dial(ctx, "tcp", netip.AddrPortFrom(address, port).String())
			results[index] = err
			if err == nil {
				_ = conn.Close()
			}
		})
	}
	probes.Wait()
	var unreachable []uint16
	for index, failure := range results {
		if errors.Is(failure, context.Canceled) {
			return "not_checked", "The Controller port check was canceled."
		}
		if failure != nil {
			unreachable = append(unreachable, ports[index])
		}
	}
	switch len(unreachable) {
	case 0:
		return "passed", "TCP 80 and 443 were reachable from the Controller. Verify both ports from outside the Host."
	case 1:
		return "warning", fmt.Sprintf(
			"The Controller could not reach TCP %d. Check the listener, Host firewall and provider ingress rules.",
			unreachable[0],
		)
	default:
		return "warning", "Both TCP 80 and 443 were unreachable from the Controller. Check the listener, Host firewall and provider ingress rules."
	}
}
