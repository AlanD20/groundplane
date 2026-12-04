package operatorchatauth

import (
	"context"
	"net"
	"net/netip"
	"net/url"
	"time"

	"github.com/AlanD20/groundplane/internal/common/controllerendpoint"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const setupOriginKey = "console-origin"

func (service *Service) loadOrigin(ctx context.Context) error {
	value, revision, err := service.store.Get(ctx, setupOriginKey)
	if err != nil || revision == 0 {
		return err
	}
	origin, err := canonicalHTTPSOrigin(string(value))
	if err != nil {
		return err
	}
	service.origin.Store(&origin)
	return nil
}

// Enable binds AI Chat once. A replay of the same origin is safe even if
// another request won the transaction or the Controller has restarted.
func (service *Service) Enable(ctx context.Context, requested, verified string) error {
	origin, err := canonicalHTTPSOrigin(requested)
	if err != nil {
		return err
	}
	if origin != verified {
		return errs.New(errs.KindRequestForbidden, "Open the entered private HTTPS Console address to enable AI Chat")
	}
	if service.Origin() == "" {
		if err := verifyPrivateAddress(ctx, origin); err != nil {
			return err
		}
		applied, err := service.store.Apply(ctx,
			map[string]int64{setupOriginKey: 0}, map[string][]byte{setupOriginKey: []byte(origin)})
		if err != nil {
			return err
		}
		if applied {
			service.origin.Store(&origin)
		} else if err := service.loadOrigin(ctx); err != nil {
			return err
		}
	}
	if service.Origin() != origin {
		return errs.New(errs.KindStateConflict, "AI Chat already uses a different Console address")
	}
	return nil
}

func verifyPrivateAddress(ctx context.Context, origin string) error {
	address, err := url.Parse(origin)
	if err != nil {
		return invalidOrigin()
	}
	host := address.Hostname()
	if _, err := netip.ParseAddr(host); err == nil {
		// Literal addresses were checked by canonicalHTTPSOrigin.
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	addresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil || len(addresses) == 0 {
		return errs.New(
			errs.KindValidationFailed,
			"The Controller could not resolve the Console hostname to a private address",
		)
	}
	for _, address := range addresses {
		if !address.IsLoopback() && !(address.Is4() && (address.IsPrivate() || controllerendpoint.IsTailnet(address))) {
			return errs.New(
				errs.KindValidationFailed,
				"The Console hostname must resolve only to private, Tailscale, or loopback addresses",
			)
		}
	}
	return nil
}
