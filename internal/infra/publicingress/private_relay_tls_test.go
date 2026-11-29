package publicingress

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"net/netip"
	"testing"
	"time"
)

func TestPrivateRelayMutualTLS(t *testing.T) {
	ca, signer, roots := relayTestCA(t)
	edge := netip.MustParseAddr("10.142.0.11")
	origin := netip.MustParseAddr("10.142.0.12")
	clientCert := relayTestLeaf(t, ca, signer, "edge.gp.test", x509.ExtKeyUsageClientAuth, 2)
	serverCert := relayTestLeaf(t, ca, signer, "origin.gp.test", x509.ExtKeyUsageServerAuth, 3)
	replacementCert := relayTestLeaf(t, ca, signer, "edge.gp.test", x509.ExtKeyUsageClientAuth, 4)
	edgePeer := relayTestPeer(edge, clientCert)
	originPeer := relayTestPeer(origin, serverCert)
	tests := []struct {
		name   string
		change func(*tls.Config, *tls.Config)
		source netip.Addr
		ok     bool
	}{
		{name: "exact private peers", source: edge, ok: true},
		{name: "unexpected source", source: netip.MustParseAddr("10.142.0.13")},
		{name: "missing client certificate", source: edge, change: func(client, _ *tls.Config) {
			client.Certificates = nil
		}},
		{name: "valid client chain and SAN with unapproved key", source: edge, change: func(client, _ *tls.Config) {
			client.Certificates = []tls.Certificate{replacementCert}
		}},
		{name: "incorrect origin SNI", source: edge, change: func(client, _ *tls.Config) {
			client.ServerName = "another.gp.test"
		}},
		{name: "client tries TLS 1.2", source: edge, change: func(client, _ *tls.Config) {
			client.MinVersion, client.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
		}},
		{name: "untrusted origin chain", source: edge, change: func(client, _ *tls.Config) {
			_, _, wrongRoots := relayTestCA(t)
			client.RootCAs = wrongRoots
		}},
		{name: "origin chain and SAN with unapproved key", source: edge, change: func(_, server *tls.Config) {
			server.Certificates = []tls.Certificate{
				relayTestLeaf(t, ca, signer, "origin.gp.test", x509.ExtKeyUsageServerAuth, 5),
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := privateRelayTLS(clientCert, roots, originPeer, false)
			if err != nil {
				t.Fatal(err)
			}
			server, err := privateRelayTLS(serverCert, roots, edgePeer, true)
			if err != nil {
				t.Fatal(err)
			}
			if tt.change != nil {
				tt.change(client, server)
			}
			clientErr, serverErr := relayTestHandshake(t, client, server, tt.source)
			if errors.Is(clientErr, context.DeadlineExceeded) || errors.Is(serverErr, context.DeadlineExceeded) {
				t.Fatalf("relay handshake did not settle, client = %v, origin = %v", clientErr, serverErr)
			}
			if succeeded := clientErr == nil && serverErr == nil; succeeded != tt.ok {
				t.Fatalf("client = %v, origin = %v, want mutual TLS success %t", clientErr, serverErr, tt.ok)
			}
		})
	}
}

func TestPrivateRelayDialRejectsOtherAddresses(t *testing.T) {
	ca, signer, roots := relayTestCA(t)
	clientCert := relayTestLeaf(t, ca, signer, "edge.gp.test", x509.ExtKeyUsageClientAuth, 2)
	serverCert := relayTestLeaf(t, ca, signer, "origin.gp.test", x509.ExtKeyUsageServerAuth, 3)
	source := netip.MustParseAddr("10.142.0.11")
	destination := netip.MustParseAddrPort("10.142.0.12:29081")
	peer := relayTestPeer(destination.Addr(), serverCert)
	dialer, err := NewPrivateRelayDialer(source, destination, clientCert, roots, peer)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{"origin.gp.test:29081", "10.142.0.12:29082", "10.142.0.13:29081"} {
		if conn, err := dialer.DialTLSContext(t.Context(), "tcp", target); err == nil {
			_ = conn.Close()
			t.Fatalf("allowed unapproved origin %s", target)
		}
	}
	if conn, err := dialer.DialTLSContext(t.Context(), "udp", destination.String()); err == nil {
		_ = conn.Close()
		t.Fatal("allowed an unapproved transport")
	}
	if _, err := NewPrivateRelayDialer(netip.IPv4Unspecified(), destination, clientCert, roots, peer); err == nil {
		t.Fatal("allowed a wildcard source")
	}
	if _, err := NewPrivateRelayDialer(source, destination, serverCert, roots, peer); err == nil {
		t.Fatal("allowed the origin certificate to act as the edge client")
	}
	if _, err := ListenPrivateRelay(t.Context(), netip.MustParseAddrPort("0.0.0.0:29081"), serverCert, roots,
		relayTestPeer(source, clientCert)); err == nil {
		t.Fatal("allowed a wildcard listener")
	}
	if _, err := ListenPrivateRelay(t.Context(), destination, clientCert, roots,
		relayTestPeer(source, clientCert)); err == nil {
		t.Fatal("allowed the edge certificate to act as the origin server")
	}
}

func relayTestCA(t *testing.T) (*x509.Certificate, ed25519.PrivateKey, *x509.CertPool) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	return ca, key, roots
}

func relayTestLeaf(t *testing.T, ca *x509.Certificate, signer ed25519.PrivateKey, name string,
	usage x509.ExtKeyUsage, serial int64,
) tls.Certificate {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		DNSNames: []string{name}, ExtKeyUsage: []x509.ExtKeyUsage{usage}, KeyUsage: x509.KeyUsageDigitalSignature,
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, ca, pub, signer)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{raw}, PrivateKey: key, Leaf: leaf}
}

func relayTestPeer(address netip.Addr, certificate tls.Certificate) PrivateRelayPeer {
	return PrivateRelayPeer{Address: address, DNSName: certificate.Leaf.DNSNames[0],
		SPKIHash: sha256.Sum256(certificate.Leaf.RawSubjectPublicKeyInfo)}
}

type privateRelayTestConn struct {
	net.Conn
	remote *net.TCPAddr
}

func (conn privateRelayTestConn) RemoteAddr() net.Addr { return conn.remote }

func relayTestHandshake(t *testing.T, client, server *tls.Config, source netip.Addr) (error, error) {
	t.Helper()
	clientPipe, serverPipe := net.Pipe()
	defer clientPipe.Close()
	defer serverPipe.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	if err := clientPipe.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := serverPipe.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	remote := net.TCPAddrFromAddrPort(netip.AddrPortFrom(source, 12000))
	serverConn := tls.Server(privateRelayTestConn{Conn: serverPipe, remote: remote}, server)
	serverResult := make(chan error, 1)
	go func() {
		if err := serverConn.HandshakeContext(ctx); err != nil {
			serverResult <- err
			return
		}
		_, err := serverConn.Write([]byte{1})
		serverResult <- err
	}()
	clientConn := tls.Client(clientPipe, client)
	clientErr := clientConn.HandshakeContext(ctx)
	if clientErr == nil {
		var marker [1]byte
		_, clientErr = io.ReadFull(clientConn, marker[:])
		if clientErr == nil && marker != [1]byte{1} {
			t.Error("received unexpected response from the authenticated origin")
		}
	}
	_ = clientPipe.Close()
	return clientErr, <-serverResult
}
