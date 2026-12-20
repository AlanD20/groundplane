package composehelper

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"net"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

// PostgresReplicationTLSMaterial is local protected material for one reviewed
// standby. Only the public proof should leave the protected file owner.
type PostgresReplicationTLSMaterial struct {
	CA                 []byte
	SourceCertificate  []byte
	SourceKey          []byte
	StandbyCertificate []byte
	StandbyKey         []byte
}

func (material *PostgresReplicationTLSMaterial) Clear() {
	clear(material.SourceKey)
	clear(material.StandbyKey)
	*material = PostgresReplicationTLSMaterial{}
}

type PostgresReplicationTLSProof = backingchange.PostgresReplicationTLSProof

// GeneratePostgresReplicationTLS generates distinct server and client keys
// for the reserved private source IP and exact slot role. The signing key
// stays ephemeral. The returned files must remain under local Agent custody.
func GeneratePostgresReplicationTLS(scope PostgresReplicationSlotInput, sourceAddress, standbyAddress netip.Addr,
	at time.Time,
) (_ PostgresReplicationTLSMaterial, _ PostgresReplicationTLSProof, resultErr error) {
	var material PostgresReplicationTLSMaterial
	var noProof PostgresReplicationTLSProof
	recipe, err := RenderPostgresStandbyAccessRecipe(scope, sourceAddress, standbyAddress)
	if err != nil || scope.Attempt.StartedAt == nil || at.Before(*scope.Attempt.StartedAt) ||
		!at.Before(scope.Attempt.Deadline.Truncate(time.Second)) {
		return material, noProof, invalidReplicationProbe()
	}
	defer func() {
		if resultErr != nil {
			material.Clear()
		}
	}()
	start := at.UTC().Add(-30 * time.Second).Truncate(time.Second)
	end := scope.Attempt.Deadline.UTC().Truncate(time.Second)
	root := &x509.Certificate{Subject: pkix.Name{CommonName: scope.Attempt.ID}, NotBefore: start, NotAfter: end,
		BasicConstraintsValid: true, IsCA: true, MaxPathLenZero: true, KeyUsage: x509.KeyUsageCertSign}
	ca, key, err := issuePostgresReplicationCertificate(root, nil, nil)
	if err != nil {
		return material, noProof, err
	}
	material.CA = postgresReplicationCertificatePEM(ca)
	source := &x509.Certificate{Subject: pkix.Name{CommonName: sourceAddress.String()}, NotBefore: start, NotAfter: end,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{sourceAddress.AsSlice()}}
	material.SourceCertificate, material.SourceKey, err = issuePostgresReplicationLeaf(source, ca, key)
	if err != nil {
		return material, noProof, err
	}
	standby := &x509.Certificate{Subject: pkix.Name{CommonName: recipe.Role}, NotBefore: start, NotAfter: end,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	material.StandbyCertificate, material.StandbyKey, err = issuePostgresReplicationLeaf(standby, ca, key)
	if err != nil {
		return material, noProof, err
	}
	proof, err := InspectPostgresReplicationTLS(scope, sourceAddress, standbyAddress, material, at)
	return material, proof, err
}

// InspectPostgresReplicationTLS validates the exact pair and role against
// the approved attempt. Its proof can be compared on re-opening the files.
func InspectPostgresReplicationTLS(scope PostgresReplicationSlotInput, sourceAddress, standbyAddress netip.Addr,
	material PostgresReplicationTLSMaterial, at time.Time,
) (PostgresReplicationTLSProof, error) {
	var zero PostgresReplicationTLSProof
	recipe, err := RenderPostgresStandbyAccessRecipe(scope, sourceAddress, standbyAddress)
	if err != nil || scope.Attempt.StartedAt == nil || at.Before(*scope.Attempt.StartedAt) ||
		!at.Before(scope.Attempt.Deadline) {
		return zero, invalidReplicationProbe()
	}
	ca := parsePostgresReplicationCertificate(material.CA)
	end := scope.Attempt.Deadline.UTC().Truncate(time.Second)
	if ca == nil || !ca.BasicConstraintsValid || !ca.IsCA || !ca.MaxPathLenZero ||
		ca.Subject.CommonName != scope.Attempt.ID || ca.KeyUsage != x509.KeyUsageCertSign || !ca.NotAfter.Equal(end) ||
		!at.Before(end) || ca.CheckSignatureFrom(ca) != nil {
		return zero, invalidReplicationProbe()
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	source, err := openPostgresReplicationTLSLeaf(material.SourceCertificate, material.SourceKey, ca, roots, at,
		x509.ExtKeyUsageServerAuth, sourceAddress.String())
	if err != nil || len(source.IPAddresses) != 1 || !source.IPAddresses[0].Equal(sourceAddress.AsSlice()) {
		return zero, invalidReplicationProbe()
	}
	standby, err := openPostgresReplicationTLSLeaf(material.StandbyCertificate, material.StandbyKey, ca, roots, at,
		x509.ExtKeyUsageClientAuth, "")
	if err != nil || standby.Subject.CommonName != recipe.Role || len(standby.IPAddresses) != 0 ||
		bytes.Equal(source.RawSubjectPublicKeyInfo, standby.RawSubjectPublicKeyInfo) ||
		bytes.Equal(source.RawSubjectPublicKeyInfo, ca.RawSubjectPublicKeyInfo) ||
		bytes.Equal(standby.RawSubjectPublicKeyInfo, ca.RawSubjectPublicKeyInfo) {
		return zero, invalidReplicationProbe()
	}
	return PostgresReplicationTLSProof{RecipeSHA256: recipe.SHA256, CASHA256: postgresReplicationCertificateSHA(ca),
		SourceSHA256: postgresReplicationCertificateSHA(
			source,
		), StandbySHA256: postgresReplicationCertificateSHA(standby),
		ExpiresAt: end}, nil
}

func issuePostgresReplicationCertificate(template, parent *x509.Certificate, signer *ecdsa.PrivateKey) (
	*x509.Certificate, *ecdsa.PrivateKey, error,
) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, invalidReplicationProbe()
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, nil, invalidReplicationProbe()
	}
	template.SerialNumber = serial.Add(serial, big.NewInt(1))
	if parent == nil {
		parent, signer = template, key
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, signer)
	if err != nil {
		return nil, nil, invalidReplicationProbe()
	}
	cert, err := x509.ParseCertificate(raw)
	if err != nil {
		return nil, nil, invalidReplicationProbe()
	}
	return cert, key, nil
}

func issuePostgresReplicationLeaf(template, ca *x509.Certificate, signer *ecdsa.PrivateKey) ([]byte, []byte, error) {
	cert, key, err := issuePostgresReplicationCertificate(template, ca, signer)
	if err != nil {
		return nil, nil, err
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, invalidReplicationProbe()
	}
	defer clear(der)
	return postgresReplicationCertificatePEM(cert), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

func openPostgresReplicationTLSLeaf(certPEM, keyPEM []byte, ca *x509.Certificate, roots *x509.CertPool, at time.Time,
	usage x509.ExtKeyUsage, address string,
) (*x509.Certificate, error) {
	cert := parsePostgresReplicationCertificate(certPEM)
	if cert == nil || cert.IsCA || !cert.BasicConstraintsValid || cert.KeyUsage != x509.KeyUsageDigitalSignature ||
		len(cert.ExtKeyUsage) != 1 || cert.ExtKeyUsage[0] != usage || len(cert.UnknownExtKeyUsage) != 0 ||
		len(cert.DNSNames) != 0 || len(cert.EmailAddresses) != 0 || len(cert.URIs) != 0 ||
		!cert.NotBefore.Equal(
			ca.NotBefore,
		) || !cert.NotAfter.Equal(ca.NotAfter) || !canonicalPostgresReplicationKey(keyPEM) {
		return nil, invalidReplicationProbe()
	}
	if _, err := tls.X509KeyPair(certPEM, keyPEM); err != nil {
		return nil, invalidReplicationProbe()
	}
	if _, err := cert.Verify(x509.VerifyOptions{Roots: roots, CurrentTime: at, DNSName: address, KeyUsages: []x509.ExtKeyUsage{usage}}); err != nil {
		return nil, invalidReplicationProbe()
	}
	return cert, nil
}

func canonicalPostgresReplicationKey(encoded []byte) bool {
	if len(encoded) == 0 || len(encoded) > 4096 {
		return false
	}
	block, tail := pem.Decode(encoded)
	if block == nil {
		return false
	}
	defer clear(block.Bytes)
	canonical := pem.EncodeToMemory(block)
	defer clear(canonical)
	return block.Type == "PRIVATE KEY" && len(block.Headers) == 0 && len(tail) == 0 && bytes.Equal(canonical, encoded)
}

func parsePostgresReplicationCertificate(encoded []byte) *x509.Certificate {
	if len(encoded) == 0 || len(encoded) > 4096 {
		return nil
	}
	block, tail := pem.Decode(encoded)
	if block == nil || block.Type != "CERTIFICATE" || len(tail) != 0 || len(block.Headers) != 0 ||
		!bytes.Equal(encoded, pem.EncodeToMemory(block)) {
		return nil
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil
	}
	return cert
}

func postgresReplicationCertificatePEM(cert *x509.Certificate) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
}

func postgresReplicationCertificateSHA(cert *x509.Certificate) string {
	digest := sha256.Sum256(cert.Raw)
	return hex.EncodeToString(digest[:])
}
