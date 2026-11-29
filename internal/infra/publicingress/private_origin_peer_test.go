package publicingress

import (
	"crypto/sha256"
	"crypto/x509"
	"net/netip"
	"testing"
)

func TestPrivateOriginPublicPeerUsesOnlyTheConfiguredExactSAN(t *testing.T) {
	ca, signer, _ := relayTestCA(t)
	certificate := relayTestLeaf(t, ca, signer, "origin.example.test", x509.ExtKeyUsageServerAuth, 2)
	bind := PrivateOriginBinding{Listen: netip.MustParseAddrPort("10.92.0.10:29081")}
	peer, err := privateOriginPublicPeer(bind, certificate.Leaf, "origin.example.test")
	if err != nil || peer.Address != bind.Listen || peer.DNSName != "origin.example.test" ||
		peer.SPKI != sha256.Sum256(
			certificate.Leaf.RawSubjectPublicKeyInfo,
		) || peer.ExpiresAt != certificate.Leaf.NotAfter {
		t.Fatalf("public identity does not match the configured address and validated leaf: %v", err)
	}
	for _, name := range []string{"another.example.test", "", "*.example.test"} {
		if _, err := privateOriginPublicPeer(bind, certificate.Leaf, name); err == nil {
			t.Fatalf("auto-selected an alternate identity for %q", name)
		}
	}
	wildcard := relayTestLeaf(t, ca, signer, "*.example.test", x509.ExtKeyUsageServerAuth, 3)
	if _, err := privateOriginPublicPeer(bind, wildcard.Leaf, "origin.example.test"); err == nil {
		t.Fatal("accepted a wildcard certificate without the configured exact SAN")
	}
}
