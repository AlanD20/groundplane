package publicingressoperator

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/controller/publicingress"
)

func TestControllerDNSLabelsWhatTheResolverCanProve(t *testing.T) {
	public4 := netip.MustParseAddr("8.8.4.4")
	public6 := netip.MustParseAddr("2001:4860:4860::8844")
	private := netip.MustParseAddr("10.0.0.10")
	cases := []struct {
		name      string
		addresses []netip.Addr
		listeners []netip.Addr
		err       error
		status    string
		message   string
	}{
		{"matching addresses", []netip.Addr{public4, public6}, []netip.Addr{public4, public6}, nil, "passed", "match"},
		{"partially matching", []netip.Addr{public4, public6}, []netip.Addr{public4}, nil, "warning", "differ"},
		{"local bind behind NAT", []netip.Addr{public4}, []netip.Addr{private}, nil, "not_checked", "For NAT"},
		{"split DNS", []netip.Addr{public4, private}, []netip.Addr{public4}, nil, "warning", "non-public"},
		{"missing records", nil, nil, &net.DNSError{IsNotFound: true}, "warning", "no address records"},
		{"lookup timeout", nil, nil, context.DeadlineExceeded, "warning", "timed out"},
		{"resolver failure", nil, nil, errors.New("private resolver details"), "warning", "could not resolve"},
		{"canceled lookup", nil, nil, context.Canceled, "not_checked", "canceled"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, message := describeControllerDNS(tc.addresses, tc.listeners, tc.err)
			if status != tc.status || !strings.Contains(message, tc.message) {
				t.Fatalf("got %s %q, want %s containing %q", status, message, tc.status, tc.message)
			}
			if strings.Contains(message, "private resolver details") {
				t.Fatal("resolver error leaked into the public message")
			}
		})
	}
}

func TestControllerDNSChecksUseBoundedAbsoluteNamesInReviewOrder(t *testing.T) {
	hostnames := make([]string, maximumDNSHostnames+2)
	for i := range hostnames {
		hostnames[i] = fmt.Sprintf("route-%02d.example.com", i)
	}
	address := netip.MustParseAddr("8.8.4.4")
	review := publicingress.Preview{
		Hostnames: hostnames,
		Desired:   publicingress.Desired{Addresses: []netip.Addr{address}},
	}
	var called atomic.Int32
	checks := controllerDNSChecks(t.Context(), review,
		func(ctx context.Context, family, hostname string) ([]netip.Addr, error) {
			called.Add(1)
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > controllerDNSTimeout {
				t.Error("lookup is missing its review deadline")
			}
			if family != "ip" || !strings.HasSuffix(hostname, ".") {
				t.Errorf("expected a dual-stack absolute DNS lookup, got %s %q", family, hostname)
			}
			return []netip.Addr{address}, nil
		},
	)
	if n := called.Load(); n != maximumDNSHostnames || len(checks) != maximumDNSHostnames+1 {
		t.Fatalf("got %d lookups and %d checks", n, len(checks))
	}
	for i, check := range checks[:maximumDNSHostnames] {
		if check.Status != "passed" || check.Scope != "Controller DNS · "+hostnames[i] {
			t.Fatalf("check %d differs from its reviewed hostname: %+v", i, check)
		}
	}
	if check := checks[maximumDNSHostnames]; check.Status != "not_checked" ||
		!strings.Contains(check.Message, "remaining 2") {
		t.Fatalf("unchecked hostnames were not reported: %+v", check)
	}
}
