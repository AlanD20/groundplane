// Package dnsname owns the canonical DNS hostname grammar shared by Route and
// CoreDNS validation.
package dnsname

import (
	"net/netip"
	"strings"
)

const maxNameLength = 253
const MaximumPublicHostnames = 512

// Valid reports whether value is a canonical lowercase ASCII DNS name within
// the standard 253-byte hostname limit.
func Valid(value string) bool {
	return ValidWithin(value, maxNameLength)
}

// ValidExactPublicHostnames accepts a bounded set of distinct DNS names that
// identify whole public hostnames. It excludes wildcard and URL syntax.
func ValidExactPublicHostnames(names []string) bool {
	if len(names) > MaximumPublicHostnames {
		return false
	}
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if !Valid(name) || !strings.Contains(name, ".") {
			return false
		}
		if _, duplicate := seen[name]; duplicate {
			return false
		}
		seen[name] = struct{}{}
	}
	return true
}

// ValidWithin reports whether value is a canonical lowercase ASCII DNS name
// within maxLength bytes. Callers use the bounded form for DNS wire contexts
// that reserve bytes for other record data.
func ValidWithin(value string, maxLength int) bool {
	if maxLength <= 0 || value == "" || len(value) > maxLength || value[len(value)-1] == '.' {
		return false
	}
	if _, err := netip.ParseAddr(value); err == nil {
		return false
	}
	for _, label := range splitLabels(value) {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for index := range len(label) {
			character := label[index]
			if (character < 'a' || character > 'z') && (character < '0' || character > '9') && character != '-' {
				return false
			}
		}
	}
	return true
}

func splitLabels(value string) []string {
	labels := make([]string, 0, 4)
	start := 0
	for index := range value {
		if value[index] != '.' {
			continue
		}
		labels = append(labels, value[start:index])
		start = index + 1
	}
	return append(labels, value[start:])
}
