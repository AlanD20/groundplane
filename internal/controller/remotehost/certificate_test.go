package remotehost

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"math/big"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	record "github.com/AlanD20/groundplane/internal/common/remotehost"
)

func TestIssuedAgentCertificateAllowsBoundedClientClockLag(t *testing.T) {
	issued := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	request, err := parseCSR(newRenewalCSR(t))
	if err != nil {
		t.Fatal(err)
	}
	identity := record.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1}
	for _, test := range []struct {
		name        string
		issuerStart time.Time
		issuerEnd   time.Time
		firstValid  time.Time
		expiry      time.Time
	}{
		{"client clock lag", issued.Add(-time.Hour), issued.Add(48 * time.Hour),
			issued.Add(-30 * time.Second), issued.Add(24 * time.Hour)},
		{"issuer boundaries", issued.Add(-4 * time.Second), issued.Add(time.Minute),
			issued.Add(-4 * time.Second), issued.Add(time.Minute)},
	} {
		t.Run(test.name, func(t *testing.T) {
			public, key, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			issuer := &x509.Certificate{
				SerialNumber: big.NewInt(1), NotBefore: test.issuerStart, NotAfter: test.issuerEnd,
				BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
			}
			issuer.Raw, err = x509.CreateCertificate(rand.Reader, issuer, issuer, public, key)
			if err != nil {
				t.Fatal(err)
			}
			authority, err := NewAuthority(issuer, key)
			if err != nil {
				t.Fatal(err)
			}
			for _, invalid := range []time.Time{test.issuerStart.Add(-time.Second), test.issuerEnd} {
				if _, _, err := authority.issue(identity, request, invalid); err == nil {
					t.Fatalf("issued outside the issuer validity window at %v", invalid)
				}
			}
			der, expires, err := authority.issue(identity, request, issued)
			if err != nil {
				t.Fatal(err)
			}
			leaf, err := x509.ParseCertificate(der)
			if err != nil {
				t.Fatal(err)
			}
			got, valid := record.CertificateIdentity(leaf)
			if !valid || got != identity || !expires.Equal(test.expiry) || !leaf.NotAfter.Equal(test.expiry) ||
				!leaf.NotBefore.Equal(test.firstValid) {
				t.Fatalf("unexpected credential: %v, %v, validity %v to %v, receipt expiry %v",
					got, valid, leaf.NotBefore, leaf.NotAfter, expires)
			}
			verify := x509.VerifyOptions{
				Roots: authority.ClientRoots(), CurrentTime: test.firstValid,
				KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			}
			if _, err := leaf.Verify(verify); err != nil {
				t.Fatalf("lagging client could not verify the new credential: %v", err)
			}
			verify.CurrentTime = test.firstValid.Add(-time.Second)
			if _, err := leaf.Verify(verify); err == nil {
				t.Fatal("credential was valid before the bounded allowance")
			}
		})
	}
}
