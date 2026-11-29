package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
)

func TestRemoteHandshakeReloadsOnlyCurrentEnrolledCredential(t *testing.T) {
	now := time.Now()
	active := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1}
	caKey := remoteTestKey(t)
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test Agent enrollment CA"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	ca, err := x509.ParseCertificate(remoteTestCertificate(t, caTemplate, caTemplate, caKey, caKey))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	issue := func(leaf *x509.Certificate) tls.Certificate {
		leaf.NotBefore, leaf.NotAfter = caTemplate.NotBefore, caTemplate.NotAfter
		leaf.KeyUsage = x509.KeyUsageDigitalSignature
		key := remoteTestKey(t)
		return tls.Certificate{
			Certificate: [][]byte{remoteTestCertificate(t, leaf, ca, key, caKey)},
			PrivateKey:  key,
		}
	}
	serverCertificate := issue(&x509.Certificate{
		SerialNumber: big.NewInt(2), DNSNames: []string{"controller.example"},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	agentCertificate := func(serial int64, identity remotehost.Identity) tls.Certificate {
		return issue(&x509.Certificate{
			SerialNumber: big.NewInt(serial), URIs: []*url.URL{remotehost.IdentityURI(identity)},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		})
	}
	current := agentCertificate(3, active)
	var loadErr error
	remote := RemoteChannel{
		ControllerName: "controller.example", Roots: roots, EnrollmentAuthority: ca, Identity: active,
		LoadCertificate: func() (tls.Certificate, error) {
			return current, loadErr
		},
	}
	tlsClient := remote.clientTLS()
	tlsServer := &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverCertificate},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots,
	}
	handshake := func(wantSerial int64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		clientSide, serverSide := net.Pipe()
		defer func() { _ = clientSide.Close() }()
		defer func() { _ = serverSide.Close() }()
		client := tls.Client(clientSide, tlsClient)
		server := tls.Server(serverSide, tlsServer)
		done := make(chan error, 1)
		go func() {
			done <- server.HandshakeContext(ctx)
		}()
		clientErr := client.HandshakeContext(ctx)
		if clientErr != nil {
			_ = clientSide.Close()
		}
		serverErr := <-done
		if wantSerial == 0 {
			if clientErr == nil || serverErr == nil {
				t.Fatalf(
					"handshake unexpectedly accepted an unavailable or invalid credential, client %v, server %v",
					clientErr,
					serverErr,
				)
			}
			return
		}
		if clientErr != nil || serverErr != nil {
			t.Fatalf("mTLS handshake failed, client %v, server %v", clientErr, serverErr)
		}
		peers := server.ConnectionState().PeerCertificates
		if len(peers) != 1 || peers[0].SerialNumber.Int64() != wantSerial {
			t.Fatalf("mTLS server did not receive certificate serial %d", wantSerial)
		}
	}
	handshake(3)
	current = agentCertificate(4, active)
	handshake(4)
	wrong := active
	wrong.Generation++
	current = agentCertificate(5, wrong)
	handshake(0)
	loadErr = errors.New("test credential is unavailable")
	handshake(0)
}
