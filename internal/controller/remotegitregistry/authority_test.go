package remotegitregistry

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	enrollment "github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// A previously verified TLS peer can still have its enrollment withdrawn.
// Granting an object also requires the active Fetch's exact typed descriptor.
func TestAuthorityRequiresCurrentEnrollmentAndStartedDescriptor(t *testing.T) {
	identity := enrollment.Identity{
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 3,
	}
	issuer, signer := authorityCertificate(t, nil, nil, &x509.Certificate{
		SerialNumber: big.NewInt(
			1,
		), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	})
	leaf, _ := authorityCertificate(t, issuer, signer, &x509.Certificate{
		SerialNumber: big.NewInt(2), KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{
			x509.ExtKeyUsageClientAuth,
		}, URIs: []*url.URL{enrollment.IdentityURI(identity)},
	})
	ca, err := remotehost.NewAuthority(issuer, signer)
	if err != nil {
		t.Fatal(err)
	}
	chains, err := leaf.Verify(x509.VerifyOptions{Roots: ca.ClientRoots(),
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	if err != nil {
		t.Fatal(err)
	}
	repository := &authorityEnrollment{current: enrollment.VersionedHost{
		Revision: 7,
		Host: enrollment.Host{
			ID: identity.HostID, Name: "destination", Generation: identity.Generation,
			Agent: &enrollment.AgentCredential{AgentID: identity.AgentID,
				Certificate: enrollment.CertificateCredential{
					Digest:    sha256.Sum256(leaf.Raw),
					ExpiresAt: leaf.NotAfter,
				}},
		},
	}}
	service, err := remotehost.New(repository, ca)
	if err != nil {
		t.Fatal(err)
	}
	plan := authorityPlan(identity)
	started, calls := false, 0
	authority, err := NewAuthority(
		service,
		func(_ context.Context, peer enrollment.Authorization, serviceID, requestID string) (
			remoteimages.Plan, string, error,
		) {
			calls++
			if !started || peer.Identity != identity || peer.HostRevision != 7 ||
				serviceID != testService ||
				requestID != testRequest {
				return remoteimages.Plan{}, "", errs.New(
					errs.KindStateConflict,
					"no active fetch for this authority",
				)
			}
			return plan, testAttempt, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	state := tls.ConnectionState{HandshakeComplete: true, Version: tls.VersionTLS13,
		PeerCertificates: []*x509.Certificate{leaf}, VerifiedChains: chains}
	probe := Resource{Kind: Probe}
	if grant, err := authority.Authorize(t.Context(), state, probe); err != nil ||
		grant != (Grant{}) ||
		calls != 0 {
		t.Fatal("authenticated probe unexpectedly consumed Fetch authority")
	}
	manifest := Resource{
		Kind:      Manifest,
		ServiceID: testService,
		RequestID: testRequest,
		Digest:    plan.Image.ManifestDigest,
	}
	if _, err := authority.Authorize(t.Context(), state, manifest); err == nil {
		t.Fatal("unstarted Fetch received an image grant")
	}
	started = true
	blob := Resource{
		Kind:      Blob,
		ServiceID: testService,
		RequestID: testRequest,
		Digest:    plan.Image.ConfigDigest,
	}
	for _, test := range []struct {
		object Resource
		size   int64
	}{{manifest, 17}, {blob, 23}, {Resource{Kind: Blob, ServiceID: testService, RequestID: testRequest, Digest: manifest.Digest}, 0},
		{Resource{Kind: Manifest, ServiceID: testService, RequestID: testRequest, Digest: blob.Digest}, 0}} {
		grant, err := authority.Authorize(t.Context(), state, test.object)
		if (test.size == 0 && err == nil) ||
			(test.size != 0 && (err != nil || grant != (Grant{AttemptID: testAttempt, Digest: test.object.Digest, Size: test.size}))) {
			t.Fatalf("unexpected grant for kind %v: %#v, %v", test.object.Kind, grant, err)
		}
	}
	plan.Executor.HostID = ids.New(ids.KindHost)
	if _, err := authority.Authorize(t.Context(), state, manifest); err == nil {
		t.Fatal("another Host's Fetch received a grant")
	}
	before := calls
	repository.current.Host.Agent = nil
	for _, object := range []Resource{probe, manifest} {
		if _, err := authority.Authorize(t.Context(), state, object); err == nil ||
			calls != before {
			t.Fatal("verified TLS peer retained access after enrollment withdrawal")
		}
	}
}

type authorityEnrollment struct {
	remotehost.Repository
	current enrollment.VersionedHost
}

func (fixture *authorityEnrollment) ReadHost(
	context.Context,
	string,
) (enrollment.VersionedHost, error) {
	return fixture.current, nil
}

func authorityPlan(identity enrollment.Identity) remoteimages.Plan {
	repository := imagefetch.RegistryAuthority + "/gitdelivery/" + strings.ToLower(
		testService,
	) + "/" +
		strings.ToLower(
			testRequest,
		)
	manifest, config := "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64)
	return remoteimages.Plan{
		TaskID: ids.New(ids.KindTask), Executor: workexecution.Identity{
			Executor: workexecution.Agent, AgentID: identity.AgentID, HostID: identity.HostID, Generation: 14,
		},
		Image: imagefetch.Plan{
			Requested:      repository + "@" + manifest,
			Repository:     repository,
			ManifestDigest: manifest,
			ConfigDigest:   config,
			Architecture:   "amd64",
		},
		Git: &remoteimages.GitAuthority{
			Scope: workexecution.Scope{
				TenantID:      ids.New(ids.KindTenant),
				ProjectID:     ids.New(ids.KindProject),
				EnvironmentID: ids.New(ids.KindEnvironment),
			},
			ServiceID: testService, RequestID: testRequest, ServingReleaseID: ids.New(ids.KindDeployment), ManifestSize: 17,
			Blobs: []remoteimages.GitBlob{{Digest: config, Size: 23}},
		},
	}
}

func authorityCertificate(t *testing.T, parent *x509.Certificate, signer ed25519.PrivateKey,
	template *x509.Certificate,
) (*x509.Certificate, ed25519.PrivateKey) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template.NotBefore, template.NotAfter = now.Add(-time.Minute), now.Add(time.Minute)
	if parent == nil {
		parent, signer = template, private
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, public, signer)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return certificate, private
}
