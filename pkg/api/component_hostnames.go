package api

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
)

// DecodeTunnelPublicHostnames preserves the distinction between omission and
// a deliberately empty list for both the HTTP variants and CLI config files.
func DecodeTunnelPublicHostnames(raw json.RawMessage) (*[]string, error) {
	if !present(raw) {
		return nil, nil
	}
	names, err := decodeStringArray(raw, "public_hostnames")
	if err != nil {
		return nil, err
	}
	if err := validateTunnelPublicHostnames(&names); err != nil {
		return nil, err
	}
	return &names, nil
}

func validateTunnelPublicHostnames(names *[]string) error {
	if names != nil && (*names == nil || !dnsname.ValidExactPublicHostnames(*names)) {
		return invalidComponentConfig(
			"public_hostnames requires an array of up to %d unique lowercase DNS hostnames",
			dnsname.MaximumPublicHostnames,
		)
	}
	return nil
}
