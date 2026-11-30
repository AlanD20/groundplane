package agent

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net/url"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RUN-13/IMG-01. Engine access belongs to the exact authenticated session leaf
// and is withdrawn on a failed probe or replacement of the durable selection.
func TestManagedGitReadinessFollowsSessionLeaf(t *testing.T) {
	active := remotehost.Identity{
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	now := time.Now()
	caKey := remoteTestKey(t)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	ca, err := x509.ParseCertificate(remoteTestCertificate(t, template, template, caKey, caKey))
	if err != nil {
		t.Fatal(err)
	}
	issue := func(serial int64) tls.Certificate {
		key := remoteTestKey(t)
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(
				serial,
			), NotBefore: template.NotBefore, NotAfter: template.NotAfter,
			KeyUsage: x509.KeyUsageDigitalSignature,
			URIs: []*url.URL{
				remotehost.IdentityURI(active),
			}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}
		return tls.Certificate{
			PrivateKey:  key,
			Certificate: [][]byte{remoteTestCertificate(t, leaf, ca, key, caKey)},
		}
	}
	selected := issue(2)
	remote := RemoteChannel{Identity: active, EnrollmentAuthority: ca,
		LoadCertificate: func() (tls.Certificate, error) { return selected, nil }}
	initial := sha256.Sum256(selected.Certificate[0])
	session := &managedGitStream{connection: &remoteAgentConnection{
		renewal: &remoteCertificateRenewal{remote: remote}, certificate: initial,
	}}
	calls := 0
	probe := func(_ context.Context, selected tls.Certificate) error {
		calls++
		if sha256.Sum256(selected.Certificate[0]) != initial {
			return errs.New(errs.KindStateConflict, "Engine received a different leaf")
		}
		return nil
	}
	if sessionManagedGitReady(session) {
		t.Fatal("unprobed session advertised managed Git")
	}
	session.refresh(t.Context(), probe)
	if !sessionManagedGitReady(session) || calls != 1 {
		t.Fatal("matching session leaf did not advertise after a successful probe")
	}
	expired := time.Now().Add(-managedGitProbeLifetime)
	session.lastProof.Store(&expired)
	if sessionManagedGitReady(session) {
		t.Fatal("an old Engine proof remained usable")
	}
	session.refresh(t.Context(), func(context.Context, tls.Certificate) error {
		return errs.New(errs.KindRequestUnavailable, "fixture gateway unavailable")
	})
	if sessionManagedGitReady(session) {
		t.Fatal("failed probe left the capability advertised")
	}
	session.refresh(t.Context(), probe)
	selected = issue(3)
	if sessionManagedGitReady(session) {
		t.Fatal("old session continued to advertise after certificate rotation")
	}
	session.refresh(t.Context(), probe)
	if sessionManagedGitReady(session) || calls != 2 {
		t.Fatal("old session probed again after the new leaf was selected")
	}
}
