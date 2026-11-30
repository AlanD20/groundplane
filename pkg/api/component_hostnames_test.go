package api

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestTunnelPublicHostnameDeclarationsRoundTrip(t *testing.T) {
	prefixes := []struct {
		prefix string
		value  func() any
	}{
		{
			`{"implementation":"cloudflare-tunnel","zone_ids":["net_01ARZ3NDEKTSV4RRFFQ69G5FAV"],"token_entry":"TUNNEL_TOKEN"`,
			func() any { return new(ComponentConfig) },
		},
		{
			`{"implementation":"cloudflare-tunnel","zone_ids":["net_01ARZ3NDEKTSV4RRFFQ69G5FAV"],"credential":{"mode":"environment","token_entry":"TUNNEL_TOKEN"}`,
			func() any { return new(ComponentConfigMutationInput) },
		},
	}
	for _, variant := range prefixes {
		for _, suffix := range []string{"}", `,"public_hostnames":[]}`, `,"public_hostnames":["app.example.net"]}`} {
			message := variant.prefix + suffix
			value := variant.value()
			if err := json.Unmarshal([]byte(message), value); err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			if string(raw) != message {
				t.Fatalf("declaration changed on round trip: %s", raw)
			}
		}
		for _, value := range []string{`null`, `["single"]`, `["*.example.net"]`, `["APP.example.net"]`, `["192.0.2.1"]`, `["app.example.net","app.example.net"]`} {
			message := variant.prefix + `,"public_hostnames":` + value + "}"
			if err := json.Unmarshal([]byte(message), variant.value()); err == nil ||
				!strings.Contains(err.Error(), "public_hostnames") {
				t.Fatalf("invalid declaration %s returned %v", value, err)
			}
		}
	}
}
