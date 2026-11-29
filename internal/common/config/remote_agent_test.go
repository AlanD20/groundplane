package config

import (
	"strings"
	"testing"
)

func TestPrivateOriginConfigRequiresRemoteEnrollmentAndPinnedImage(t *testing.T) {
	cfg := validAgentConfig()
	image := "ghcr.io/aland20/groundplane-agent@sha256:" + strings.Repeat("a", 64)
	cfg.PrivateOrigin = &AgentPrivateOriginConfig{Image: image, DNSName: "origin.example.test"}
	if err := cfg.Validate(); err == nil {
		t.Fatal("a local Agent opted in to remote origin work")
	}
	cfg.Remote = &RemoteAgentTLSConfig{
		HostID: "host_01ARZ3NDEKTSV4RRFFQ69G5FAV", Generation: 1,
		Endpoint: "127.0.0.1:8443", ControllerServerName: "controller.example.test",
		ControllerCACertificate: "/etc/groundplane/controller-ca.pem",
		EnrollmentCACertificate: "/etc/groundplane/enrollment-ca.pem",
		Certificate:             "/etc/groundplane/agent.pem", PrivateKey: "/etc/groundplane/agent-key.pem",
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "*.example.test", "Origin.example.test", "10.92.0.10"} {
		cfg.PrivateOrigin.DNSName = name
		if err := cfg.Validate(); err == nil {
			t.Fatalf("accepted noncanonical private origin dns_name %q", name)
		}
	}
	cfg.PrivateOrigin.DNSName = "origin.example.test"
	cfg.PrivateOrigin.Image = "ghcr.io/aland20/groundplane-agent:latest"
	if err := cfg.Validate(); err == nil {
		t.Fatal("an unpinned private origin runtime was accepted")
	}
	cfg.PrivateOrigin = nil
	if err := cfg.Validate(); err != nil {
		t.Fatalf("ordinary remote install requires no private origin configuration: %v", err)
	}
}
