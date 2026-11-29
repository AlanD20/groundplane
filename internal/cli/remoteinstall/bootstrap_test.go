package remoteinstall

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"math/big"
	"testing"
	"time"
)

func TestBootstrapVerifiesPinnedControllerIdentity(t *testing.T) {
	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"controller.example.test"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Minute),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	makePeer := func() tls.ConnectionState {
		t.Helper()
		der, err := x509.CreateCertificate(rand.Reader, template, template, public, key)
		if err != nil {
			t.Fatal(err)
		}
		leaf, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf}}
	}
	peer := makePeer()
	pin := sha256.Sum256(peer.PeerCertificates[0].RawSubjectPublicKeyInfo)
	server, err := parseBootstrap("https://controller.example.test:9443", "sha256:"+hex.EncodeToString(pin[:]))
	if err != nil || server.verify(peer) != nil {
		t.Fatalf("operator-pinned Controller was rejected: %v", err)
	}
	wrongPin := server
	wrongPin.pin[0] ^= 1
	if wrongPin.verify(peer) == nil {
		t.Error("accepted a different public key")
	}
	wrongName := server
	wrongName.endpoint.Host = "other.example.test:9443"
	if wrongName.verify(peer) == nil {
		t.Error("accepted a different hostname with the same key")
	}
	template.NotBefore, template.NotAfter = now.Add(-2*time.Hour), now.Add(-time.Hour)
	if server.verify(makePeer()) == nil {
		t.Error("accepted an expired certificate with the same key")
	}
}
