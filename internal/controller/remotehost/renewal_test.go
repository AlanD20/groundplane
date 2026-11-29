package remotehost

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	record "github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/remoterenewal"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestRenewalReplaysConcurrentCSRAndRequiresConfirmation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	now := time.Now().UTC().Truncate(time.Second)
	caPublic, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-48 * time.Hour),
		NotAfter: now.Add(48 * time.Hour), BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign}
	ca.Raw, err = x509.CreateCertificate(rand.Reader, ca, ca, caPublic, caKey)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := NewAuthority(ca, caKey)
	if err != nil {
		t.Fatal(err)
	}
	identity := record.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1}
	initialCSR, err := parseCSR(newRenewalCSR(t))
	if err != nil {
		t.Fatal(err)
	}
	oldDER, oldExpires, err := authority.issue(identity, initialCSR, now.Add(-12*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	oldPeer := renewalPeer(t, oldDER, authority.issuer)
	memory := &renewalMemory{bothReady: make(chan struct{}), host: record.VersionedHost{Revision: 1, Host: record.Host{
		ID: identity.HostID, Name: "remote", Generation: identity.Generation,
		Agent: &record.AgentCredential{AgentID: identity.AgentID,
			Certificate: record.CertificateCredential{Digest: sha256.Sum256(oldDER), ExpiresAt: oldExpires}},
	}}}
	enrollment, err := New(memory, authority)
	if err != nil {
		t.Fatal(err)
	}
	enrollment.now = func() time.Time { return now }
	renewals, err := NewRenewalService(enrollment, memory)
	if err != nil {
		t.Fatal(err)
	}
	csr := newRenewalCSR(t)
	type attempt struct {
		cert MachineCertificate
		err  error
	}
	results := make(chan attempt, 2)
	for range 2 {
		go func() {
			cert, err := renewals.Renew(ctx, oldPeer, csr)
			results <- attempt{cert: cert, err: err}
		}()
	}
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || first.cert.Identity != identity ||
		!bytes.Equal(first.cert.DER, second.cert.DER) || memory.publications != 1 {
		t.Fatalf("same-CSR renewals did not replay one certificate: %v, %v, %d publications",
			first.err, second.err, memory.publications)
	}
	if _, err := renewals.Renew(ctx, oldPeer, newRenewalCSR(t)); !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
		t.Fatalf("different CSR changed a staged replacement: %v", err)
	}
	newPeer := renewalPeer(t, first.cert.DER, authority.issuer)
	if _, err := enrollment.Authorize(ctx, newPeer); !errors.Is(err, errs.New(errs.KindRequestForbidden, "")) {
		t.Fatalf("staged certificate granted work before confirmation: %v", err)
	}
	if _, err := enrollment.Authorize(ctx, oldPeer); err != nil {
		t.Fatalf("previous certificate stopped authorizing work before confirmation: %v", err)
	}
	if got, err := enrollment.Confirm(ctx, newPeer); got != identity || err != nil {
		t.Fatalf("confirmation did not promote the exact enrollment: %v, %v", got, err)
	}
	if _, err := renewals.Renew(ctx, oldPeer, csr); !errors.Is(err, errs.New(errs.KindRequestForbidden, "")) {
		t.Fatalf("former certificate retained renewal authority: %v", err)
	}
	if _, err := enrollment.Authorize(ctx, newPeer); err != nil {
		t.Fatalf("replacement certificate failed after confirmation: %v", err)
	}
}

func newRenewalCSR(t *testing.T) []byte {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		t.Fatal(err)
	}
	return csr
}

func renewalPeer(t *testing.T, der []byte, issuer *x509.Certificate) tls.ConnectionState {
	t.Helper()
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.ConnectionState{Version: tls.VersionTLS13, HandshakeComplete: true,
		PeerCertificates: []*x509.Certificate{leaf}, VerifiedChains: [][]*x509.Certificate{{leaf, issuer}}}
}

type renewalMemory struct {
	Repository
	mu           sync.Mutex
	host         record.VersionedHost
	receipt      remoterenewal.Versioned
	publications int
	bothReady    chan struct{}
	attempts     int
}

func (memory *renewalMemory) ReadHost(context.Context, string) (record.VersionedHost, error) {
	memory.mu.Lock()
	defer memory.mu.Unlock()
	return memory.host, nil
}

func (memory *renewalMemory) Read(context.Context, string) (remoterenewal.Versioned, error) {
	memory.mu.Lock()
	defer memory.mu.Unlock()
	return memory.receipt, nil
}

func (memory *renewalMemory) Publish(ctx context.Context, host record.VersionedHost, previous remoterenewal.Versioned,
	receipt remoterenewal.Receipt,
) (bool, error) {
	memory.mu.Lock()
	memory.attempts++
	if memory.attempts == 2 {
		close(memory.bothReady)
	}
	memory.mu.Unlock()
	select {
	case <-memory.bothReady:
	case <-ctx.Done():
		return false, ctx.Err()
	}
	memory.mu.Lock()
	defer memory.mu.Unlock()
	if memory.host.Revision != host.Revision || memory.receipt.Revision != previous.Revision {
		return false, nil
	}
	agent := *memory.host.Host.Agent
	agent.Renewal = &record.CertificateCredential{
		Digest:    sha256.Sum256(receipt.CertificateDER),
		ExpiresAt: receipt.ExpiresAt,
	}
	memory.host.Host.Agent = &agent
	memory.host.Revision++
	memory.receipt = remoterenewal.Versioned{Revision: memory.host.Revision, Receipt: receipt}
	memory.publications++
	return true, nil
}

func (memory *renewalMemory) UpdateHost(_ context.Context, revision int64, host record.Host) (bool, error) {
	memory.mu.Lock()
	defer memory.mu.Unlock()
	if memory.host.Revision != revision {
		return false, nil
	}
	memory.host = record.VersionedHost{Revision: revision + 1, Host: host}
	return true, nil
}
