package core

import (
	"encoding/json"
	"slices"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestTunnelPublicHostnameDeclarationPreservesUnknownAndEmpty(t *testing.T) {
	var omitted, declared ComponentCapabilitySettings
	if err := yaml.Unmarshal([]byte("{}"), &omitted); err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal([]byte("public_hostnames: []"), &declared); err != nil {
		t.Fatal(err)
	}
	if omitted.PublicHostnames != nil || declared.PublicHostnames == nil || len(*declared.PublicHostnames) != 0 ||
		EqualTunnelPublicHostnames(omitted.PublicHostnames, declared.PublicHostnames) {
		t.Fatal("omission and an explicit empty declaration must retain different ownership")
	}
	config := ComponentConfigForSpec(ComponentSpec{Implementation: ComponentKindEdgeCloudflare, Settings: declared})
	body, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	var stored ComponentConfig
	if err := json.Unmarshal(body, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.CloudflareTunnel == nil || stored.CloudflareTunnel.PublicHostnames == nil ||
		len(*stored.CloudflareTunnel.PublicHostnames) != 0 {
		t.Fatal("durable component config lost the explicit empty declaration")
	}
}

func TestTunnelPublicHostnamesAreCanonicalAndExact(t *testing.T) {
	input := []string{"web.example.test", "api.example.test"}
	spec := ComponentSpec{Implementation: ComponentKindEdgeCloudflare,
		Settings: ComponentCapabilitySettings{PublicHostnames: &input}}
	if err := spec.Validate(ComponentCapabilityEdgeTunnel); err != nil {
		t.Fatal(err)
	}
	projected := ComponentConfigForSpec(spec)
	want := []string{"api.example.test", "web.example.test"}
	if !slices.Equal(*projected.CloudflareTunnel.PublicHostnames, want) ||
		!EqualTunnelPublicHostnames(&input, &want) {
		t.Fatal("the declaration must have stable set ordering")
	}
	input[0] = "changed.example.test"
	if !slices.Equal(*projected.CloudflareTunnel.PublicHostnames, want) {
		t.Fatal("projected declaration is aliased to its input")
	}
	for _, invalid := range [][]string{
		{"*.example.test"}, {"https://api.example.test"}, {"API.example.test"}, {"10.0.0.1"},
		{"api.example.test", "api.example.test"},
	} {
		spec.Settings.PublicHostnames = &invalid
		if err := spec.Validate(ComponentCapabilityEdgeTunnel); err == nil {
			t.Errorf("accepted invalid declaration %v", invalid)
		}
	}
}
