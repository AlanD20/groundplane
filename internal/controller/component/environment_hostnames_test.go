package component

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/api"
	"gopkg.in/yaml.v3"
)

func TestTunnelHostnameApplyPreservesCurrentDeclarationUnlessSpecified(t *testing.T) {
	for _, scenario := range []struct {
		name     string
		value    *[]string
		expected string
	}{
		{"omitted", nil, "app.example.net"},
		{"explicit empty", &[]string{}, ""},
		{"replace", &[]string{"new.example.net"}, "new.example.net"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var document yaml.Node
			input := "implementation: cloudflare-tunnel\nsettings:\n  zone_ids: [net_old]\n  token_entry: TUNNEL_TOKEN\n  public_hostnames: [app.example.net]\n"
			if err := yaml.Unmarshal([]byte(input), &document); err != nil {
				t.Fatal(err)
			}
			spec := document.Content[0]
			config := api.ComponentConfig{CloudflareTunnel: &api.CloudflareTunnelComponentConfig{
				ZoneIDs: []string{"net_new"}, TokenEntry: "TUNNEL_TOKEN", PublicHostnames: scenario.value,
			}}
			if err := applyEnvironmentComponentConfig(spec, config); err != nil {
				t.Fatal(err)
			}
			var settings core.ComponentCapabilitySettings
			if err := yamlMappingValue(spec, "settings").Decode(&settings); err != nil {
				t.Fatal(err)
			}
			if len(settings.ZoneIDs) != 1 || settings.ZoneIDs[0] != "net_new" ||
				settings.TokenEntry != "TUNNEL_TOKEN" ||
				settings.PublicHostnames == nil {
				t.Fatalf("configuration or declaration lost: %+v", settings)
			}
			names := *settings.PublicHostnames
			if scenario.expected == "" && len(names) != 0 ||
				scenario.expected != "" && (len(names) != 1 || names[0] != scenario.expected) {
				t.Fatalf("public hostnames = %v, expected %q", names, scenario.expected)
			}
		})
	}
}
