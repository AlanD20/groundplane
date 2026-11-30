package config

import (
	"bytes"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"gopkg.in/yaml.v3"
)

func TestRemotePublicIngressControllerAndAgentMatchOnlyApprovedPolicy(t *testing.T) {
	agent := PublicIngressConfig{
		HostID: ids.New(ids.KindHost),
		Bridge: strings.Repeat("a", 64),
		Image:  "docker.io/library/caddy@sha256:" + strings.Repeat("b", 64),
		Relay: PublicIngressRelayConfig{
			Image:   "registry.example.com/groundplane/relay@sha256:" + strings.Repeat("c", 64),
			Gateway: netip.MustParseAddr("10.2.0.1"),
			EdgeIP:  netip.MustParseAddr("10.2.0.2"),
			Key:     strings.Repeat("d", 64),
		},
		AllowedBindAddresses: []netip.Addr{netip.MustParseAddr("2001:db8::5"), netip.MustParseAddr("192.0.2.3")},
	}
	agentPolicy, err := agent.RemotePublicIngressApproval()
	if err != nil {
		t.Fatal(err)
	}
	digest, err := agentPolicy.Digest()
	if err != nil {
		t.Fatal(err)
	}

	// An independent Controller file can list the same concrete bind addresses in another order.
	approval := agentPolicy
	approval.Addresses = slices.Clone(agentPolicy.Addresses)
	slices.Reverse(approval.Addresses)
	base := filepath.Join(t.TempDir(), "controller.yaml")
	if missing, err := LoadRemotePublicIngressApprovals(t.Context(), base); err != nil || len(missing.Hosts()) != 0 {
		t.Fatalf("default installation did not omit opt-in approval: %v", err)
	}
	writeRemoteIngressApprovals(t, base, approval)
	controller, err := LoadControllerPublicIngress(t.Context(), base)
	if err != nil {
		t.Fatal(err)
	}
	if controller.Local != nil {
		t.Fatal("remote-only Controller loaded a local listener")
	}
	approvals := controller.Remote
	policy, found := approvals.ForHost(agent.HostID)
	if !found || !slices.Equal(approvals.Hosts(), []string{agent.HostID}) {
		t.Fatal("could not read exact approved Host")
	}
	controllerDigest, err := policy.Digest()
	if err != nil || controllerDigest != digest || policy.RelayAddress() != agent.Relay.Listen() {
		t.Fatalf("independent Controller and Agent policy differed: %v", err)
	}
	agent.Relay.Key = strings.Repeat("e", 64)
	rotated, err := agent.RemotePublicIngressApproval()
	if err != nil {
		t.Fatal(err)
	}
	if got, err := rotated.Digest(); err != nil || got != digest {
		t.Fatalf("Host-local relay key influenced the approved public identity: %v", err)
	}
	if !policy.AllowsBind(agent.HostID, approval.Addresses[:1]) ||
		policy.AllowsBind(agent.HostID, nil) ||
		policy.AllowsBind(agent.HostID, []netip.Addr{approval.Addresses[0], approval.Addresses[0]}) ||
		policy.AllowsBind(ids.New(ids.KindHost), approval.Addresses) ||
		policy.AllowsBind(agent.HostID, []netip.Addr{netip.MustParseAddr("192.0.2.4")}) {
		t.Fatal("listener validation accepted a request outside the exact approved Host address subset")
	}
	policy.Addresses[0] = netip.MustParseAddr("192.0.2.50")
	unmodified, _ := approvals.ForHost(agent.HostID)
	if unmodified.Addresses[0] == policy.Addresses[0] {
		t.Fatal("caller mutated loaded startup approvals")
	}
	agent.PrivateEdge = &PublicIngressPrivateEdgeConfig{
		Image: agent.Relay.Image, Egress: netip.MustParseAddr("10.2.0.3"),
	}
	if _, err := agent.RemotePublicIngressApproval(); err == nil {
		t.Fatal("unsupported private edge configuration was accepted")
	}

	writeRemoteIngressApprovals(t, base, approval, approval)
	if _, err := LoadRemotePublicIngressApprovals(t.Context(), base); err == nil {
		t.Fatal("duplicate Host configuration was accepted")
	}
	writeRemoteIngressApprovals(t, base, approval)
	path := base + "." + remotePublicIngressCompanion + ".yaml"
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data = bytes.Replace(data, []byte("  bridge_id:"), []byte("  relay_key: secret\n  bridge_id:"), 1)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadRemotePublicIngressApprovals(t.Context(), base); err == nil {
		t.Fatal("Controller approval accepted a private relay key")
	}
}

func writeRemoteIngressApprovals(t *testing.T, base string, hosts ...RemotePublicIngressPolicy) {
	t.Helper()
	data, err := yaml.Marshal(struct {
		Hosts []RemotePublicIngressPolicy `yaml:"hosts"`
	}{Hosts: hosts})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(base+"."+remotePublicIngressCompanion+".yaml", data, 0o600); err != nil {
		t.Fatal(err)
	}
}
