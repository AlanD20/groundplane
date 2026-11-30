package core

import (
	"fmt"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
)

// CanonicalTunnelPublicHostnames preserves nil (unknown) and explicit empty
// (no hostnames) and returns a detached, sorted declaration.
func CanonicalTunnelPublicHostnames(names *[]string) *[]string {
	if names == nil {
		return nil
	}
	canonical := append([]string{}, (*names)...)
	slices.Sort(canonical)
	return &canonical
}

func EqualTunnelPublicHostnames(left, right *[]string) bool {
	if left == nil || right == nil {
		return left == right
	}
	return slices.Equal(*CanonicalTunnelPublicHostnames(left), *CanonicalTunnelPublicHostnames(right))
}

func validateTunnelPublicHostnames(names *[]string) error {
	if names != nil && !dnsname.ValidExactPublicHostnames(*names) {
		return fmt.Errorf("edge-tunnel: public_hostnames must contain at most %d unique exact DNS hostnames",
			dnsname.MaximumPublicHostnames)
	}
	return nil
}

func (c Component) validateTunnelConfig() error {
	tunnel := c.Config.CloudflareTunnel
	if c.Owner != ComponentOwnerEnvironment || c.Config.Caddy != nil || c.Config.Envoy != nil ||
		c.Config.CoreDNS != nil ||
		c.Enabled && (tunnel == nil || tunnel.SecretID == "" && tunnel.TokenEntry == "" || len(tunnel.ZoneIDs) == 0) ||
		tunnel != nil && (validateComponentZoneIDs(tunnel.ZoneIDs) != nil ||
			tunnel.TokenEntry != "" && (tunnel.SecretID != "" || !validTunnelTokenKey(tunnel.TokenEntry))) {
		return fmt.Errorf("component %s: Cloudflare Tunnel ownership or config is invalid", c.ID)
	}
	if tunnel != nil {
		if err := validateTunnelPublicHostnames(tunnel.PublicHostnames); err != nil {
			return fmt.Errorf("component %s: %w", c.ID, err)
		}
	}
	return nil
}
