package agent

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
)

func TestRemoteRenewalRetriesTheDurableCSRAndSelectsTheVerifiedPair(t *testing.T) {
	ctx := t.Context()
	identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 2}
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	caKey := remoteTestKey(t)
	now := time.Now()
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test Agent enrollment CA"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(2 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	ca, err := x509.ParseCertificate(remoteTestCertificate(t, caTemplate, caTemplate, caKey, caKey))
	if err != nil {
		t.Fatal(err)
	}
	newRenewal := func() *remoteCertificateRenewal {
		return &remoteCertificateRenewal{
			store:  remoteCertificateStore{directory: root, identity: identity},
			remote: RemoteChannel{Identity: identity, EnrollmentAuthority: ca},
		}
	}

	transportError := errors.New("renewal response lost")
	var firstCSR []byte
	first := newRenewal()
	if err := first.renew(ctx, now.Add(time.Minute), func(_ context.Context, csr []byte) ([]byte, error) {
		firstCSR = bytes.Clone(csr)
		if info, err := os.Stat(filepath.Join(root, first.store.name())); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatal("request submitted before the private CSR record was available")
		}
		return nil, transportError
	}); !errors.Is(err, transportError) {
		t.Fatalf("response loss was not returned, got %v", err)
	}

	wrongIdentity := identity
	wrongIdentity.Generation--
	issue := func(bound remotehost.Identity) func(context.Context, []byte) ([]byte, error) {
		return func(_ context.Context, csrBytes []byte) ([]byte, error) {
			if !bytes.Equal(firstCSR, csrBytes) {
				t.Fatal("retry sent a new CSR")
			}
			csr, err := x509.ParseCertificateRequest(csrBytes)
			if err != nil || csr.CheckSignature() != nil {
				t.Fatal("retry CSR does not prove key possession")
			}
			leaf := &x509.Certificate{
				SerialNumber: big.NewInt(2), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
				URIs: []*url.URL{remotehost.IdentityURI(bound)}, KeyUsage: x509.KeyUsageDigitalSignature,
				ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			}
			return x509.CreateCertificate(rand.Reader, leaf, ca, csr.PublicKey, caKey)
		}
	}
	if err := newRenewal().renew(ctx, now.Add(time.Minute), issue(wrongIdentity)); err == nil {
		t.Fatal("accepted a replacement for a different generation")
	}
	if err := newRenewal().renew(ctx, now.Add(time.Minute), issue(identity)); err != nil {
		t.Fatal(err)
	}
	bootstrap := func() (tls.Certificate, error) {
		t.Fatal("rotated credential fell back to the original pair")
		return tls.Certificate{}, nil
	}
	selected, err := SelectedRemoteCertificate(root, identity, bootstrap)
	if err != nil || VerifyRemoteCredential(selected, ca, identity) != nil {
		t.Fatalf("durable replacement did not select the exact validated key pair: %v", err)
	}
	storePath := filepath.Join(root, first.store.name())
	if err := os.WriteFile(storePath, []byte("broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := SelectedRemoteCertificate(root, identity, bootstrap); err == nil {
		t.Fatal("corrupt rotation state was accepted")
	}
}
