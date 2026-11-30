package publicingressoperator

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AlanD20/groundplane/internal/common/edgeconnectioncheck"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/pkg/api"
)

const (
	controllerDNSTimeout = 3 * time.Second
	maximumDNSHostnames  = 16
)

func controllerDNSChecks(
	ctx context.Context,
	review publicingress.Preview,
	lookup func(context.Context, string, string) ([]netip.Addr, error),
) []api.PublicIngressCheck {
	ctx, cancel := context.WithTimeout(ctx, controllerDNSTimeout)
	defer cancel()

	hostnames := review.Hostnames[:min(len(review.Hostnames), maximumDNSHostnames)]
	checks := make([]api.PublicIngressCheck, len(hostnames))
	var lookups sync.WaitGroup
	for i, hostname := range hostnames {
		lookups.Go(func() {
			addresses, err := lookup(ctx, "ip", hostname+".")
			status, message := describeControllerDNS(addresses, review.Desired.Addresses, err)
			checks[i] = api.PublicIngressCheck{Scope: "Controller DNS · " + hostname, Status: status, Message: message}
		})
	}
	lookups.Wait()
	if len(review.Hostnames) > len(hostnames) {
		checks = append(checks, api.PublicIngressCheck{
			Scope: "Controller DNS", Status: "not_checked",
			Message: fmt.Sprintf(
				"The review checks the first %d hostnames. Verify the remaining %d from outside the Host.",
				len(hostnames), len(review.Hostnames)-len(hostnames),
			),
		})
	}
	return checks
}

func describeControllerDNS(addresses, listeners []netip.Addr, lookupErr error) (status, message string) {
	switch {
	case errors.Is(lookupErr, context.Canceled):
		return "not_checked", "The Controller DNS lookup was canceled."
	case errors.Is(lookupErr, context.DeadlineExceeded):
		return "warning", "The Controller resolver timed out. Verify DNS from outside the Host before publishing."
	case lookupErr != nil:
		var failure *net.DNSError
		if errors.As(lookupErr, &failure) {
			switch {
			case failure.IsTimeout:
				return "warning", "The Controller resolver timed out. Verify DNS from outside the Host before publishing."
			case failure.IsNotFound:
				return "warning", "The Controller resolver found no address records. Check the public A and AAAA records."
			}
		}
		return "warning", "The Controller could not resolve this hostname. Check the resolver and public DNS."
	case len(addresses) == 0:
		return "warning", "The Controller resolver found no address records. Check the public A and AAAA records."
	case len(addresses) > edgeconnectioncheck.MaximumAddresses:
		return "warning", "The Controller resolver returned too many addresses to compare. Verify the public DNS records."
	}

	answers := make([]string, 0, len(addresses))
	matches := true
	for _, addr := range addresses {
		address := addr.Unmap()
		if !edgeconnectioncheck.PublicAddress(address) {
			return "warning", "The Controller resolver returned a non-public address. Verify DNS from outside the Host."
		}
		answers = append(answers, address.String())
		matches = matches && slices.Contains(listeners, address)
	}
	slices.Sort(answers)
	answer := strings.Join(slices.Compact(answers), ", ")
	if !slices.ContainsFunc(listeners, edgeconnectioncheck.PublicAddress) {
		return "not_checked", fmt.Sprintf(
			"The Controller resolver returned %s. For NAT, compare these records with the external address that forwards to this Host.",
			answer,
		)
	}
	if !matches {
		return "warning", fmt.Sprintf(
			"The Controller resolver returned %s. One or more addresses differ from the reviewed listener addresses. Check DNS or external forwarding.",
			answer,
		)
	}
	return "passed", fmt.Sprintf(
		"The Controller resolver returned %s. These match the reviewed listener addresses.",
		answer,
	)
}
