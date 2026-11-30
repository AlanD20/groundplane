package publicingress

import (
	"bytes"
	"encoding/json"
	"slices"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// ValidatePreviewHostnameDelta proves the existing listener, routes and TLS
// policy remain byte-equivalent after one exact root hostname is excluded.
func ValidatePreviewHostnameDelta(before, after []byte, hostname string, add bool) error {
	var baseline, candidate caddyConfig
	if decodeCaddy(before, &baseline) != nil || decodeCaddy(after, &candidate) != nil {
		return invalidPreviewDelta()
	}
	oldCount, newCount := 0, 1
	if !add {
		oldCount, newCount = 1, 0
	}
	if !stripPreviewHostname(&baseline, hostname, oldCount) || !stripPreviewHostname(&candidate, hostname, newCount) {
		return invalidPreviewDelta()
	}
	priorBytes, err := json.Marshal(baseline)
	if err != nil {
		return invalidPreviewDelta()
	}
	nextBytes, err := json.Marshal(candidate)
	if err != nil || !bytes.Equal(priorBytes, nextBytes) {
		return invalidPreviewDelta()
	}
	return nil
}

func HasExactPreviewHostname(raw []byte, hostname string) bool {
	var config caddyConfig
	return decodeCaddy(raw, &config) == nil && stripPreviewHostname(&config, hostname, 1)
}

func decodeCaddy(raw []byte, config *caddyConfig) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(config)
}

func stripPreviewHostname(config *caddyConfig, hostname string, expected int) bool {
	secure, plain := &config.Apps.HTTP.Servers.Secure, &config.Apps.HTTP.Servers.Plain
	count := 0
	secure.Routes, count = stripPreviewRoutes(secure.Routes, hostname)
	if count != expected {
		return false
	}
	plain.Routes, count = stripPreviewRoutes(plain.Routes, hostname)
	if count != expected || len(secure.TLSPolicies) != 1 {
		return false
	}
	match := secure.TLSPolicies[0].Match
	if match == nil {
		return expected == 0 && config.Apps.TLS == nil
	}
	if config.Apps.TLS == nil || len(config.Apps.TLS.Automation.Policies) != 1 {
		return false
	}
	policy := &config.Apps.TLS.Automation.Policies[0]
	if !slices.Equal(policy.Subjects, match.Names) || len(policy.Issuers) != 1 || policy.Issuers[0].Module != "acme" {
		return false
	}
	remaining := slices.DeleteFunc(match.Names, func(candidate string) bool { return candidate == hostname })
	if len(policy.Subjects)-len(remaining) != expected {
		return false
	}
	if len(remaining) == 0 {
		secure.TLSPolicies[0].Match, config.Apps.TLS = nil, nil
	} else {
		match.Names, policy.Subjects = remaining, slices.Clone(remaining)
	}
	return true
}

func stripPreviewRoutes(routes []caddyRoute, hostname string) ([]caddyRoute, int) {
	kept := make([]caddyRoute, 0, len(routes))
	count := 0
	for _, route := range routes {
		matches := slices.ContainsFunc(route.Match, func(match caddyMatch) bool {
			return slices.Contains(match.Host, hostname)
		})
		if !matches {
			kept = append(kept, route)
			continue
		}
		if len(route.Match) != 1 || !slices.Equal(route.Match[0].Host, []string{hostname}) ||
			!slices.Equal(route.Match[0].Path, []string{"/*"}) {
			return nil, -1
		}
		count++
	}
	return kept, count
}

func invalidPreviewDelta() error {
	return errs.New(errs.KindStateConflict, "preview publication would modify unrelated public ingress")
}
