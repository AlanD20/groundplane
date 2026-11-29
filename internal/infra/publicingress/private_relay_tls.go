package publicingress

import (
	"bytes"
	"context"
	"crypto"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/netip"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrivateRelayPeer binds the sole approved peer's private address and certificate identity.
type PrivateRelayPeer struct {
	Address  netip.Addr
	DNSName  string
	SPKIHash [sha256.Size]byte
}

// PrivateRelayDialer opens mutually authenticated connections to one approved origin.
type PrivateRelayDialer struct {
	destination netip.AddrPort
	dialer      tls.Dialer
}

func NewPrivateRelayDialer(source netip.Addr, destination netip.AddrPort, certificate tls.Certificate,
	roots *x509.CertPool, peer PrivateRelayPeer,
) (*PrivateRelayDialer, error) {
	if !validPrivateOrigin(destination) || destination.Addr() != peer.Address || !privateRelayIPv4(source) ||
		source == peer.Address {
		return nil, errs.New(
			errs.KindValidationFailed,
			"private relay requires distinct exact source and origin addresses",
		)
	}
	config, err := privateRelayTLS(certificate, roots, peer, false)
	if err != nil {
		return nil, err
	}
	return &PrivateRelayDialer{
		destination: destination,
		dialer: tls.Dialer{
			NetDialer: &net.Dialer{
				LocalAddr: net.TCPAddrFromAddrPort(netip.AddrPortFrom(source, 0)),
				Timeout:   5 * time.Second,
			},
			Config: config,
		},
	}, nil
}

// Dial uses the same fixed-address TLS path for an origin readiness challenge.
func (dialer *PrivateRelayDialer) Dial(ctx context.Context) (net.Conn, error) {
	if dialer == nil {
		return nil, errs.New(errs.KindValidationFailed, "private relay dial is outside the approved origin")
	}
	return dialer.DialTLSContext(ctx, "tcp4", dialer.destination.String())
}

// DialTLSContext rejects transport requests for any other destination.
func (dialer *PrivateRelayDialer) DialTLSContext(ctx context.Context, network, address string) (net.Conn, error) {
	if dialer == nil || !dialer.destination.IsValid() || (network != "tcp" && network != "tcp4") ||
		address != dialer.destination.String() {
		return nil, errs.New(errs.KindValidationFailed, "private relay dial is outside the approved origin")
	}
	conn, err := dialer.dialer.DialContext(ctx, "tcp4", address)
	if err != nil {
		return nil, errs.Wrap(errs.KindStateConflict, err)
	}
	return conn, nil
}

// ListenPrivateRelay owns one exact private binding. Accepted TLS connections
// authenticate during the handshake, before any application bytes are read.
func ListenPrivateRelay(ctx context.Context, bind netip.AddrPort, certificate tls.Certificate,
	roots *x509.CertPool, peer PrivateRelayPeer,
) (net.Listener, error) {
	if !validPrivateOrigin(bind) || bind.Addr() == peer.Address {
		return nil, errs.New(errs.KindValidationFailed, "private relay requires a distinct, exact private listener")
	}
	config, err := privateRelayTLS(certificate, roots, peer, true)
	if err != nil {
		return nil, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", bind.String())
	if err != nil {
		return nil, errs.Wrap(errs.KindStateConflict, err)
	}
	return tls.NewListener(listener, config), nil
}

func privateRelayTLS(certificate tls.Certificate, roots *x509.CertPool, peer PrivateRelayPeer,
	server bool,
) (*tls.Config, error) {
	if roots == nil || !privateRelayIPv4(peer.Address) || !dnsname.Valid(peer.DNSName) ||
		peer.SPKIHash == [sha256.Size]byte{} {
		return nil, errs.New(
			errs.KindValidationFailed,
			"private relay requires dedicated roots and an exact peer identity",
		)
	}
	localUsage, peerUsage := x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth
	if server {
		localUsage, peerUsage = peerUsage, localUsage
	}
	leaf, err := privateRelayCertificate(certificate, localUsage)
	if err != nil {
		return nil, err
	}
	certificate.Leaf = leaf
	config := &tls.Config{
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		SessionTicketsDisabled: true,
		Certificates:           []tls.Certificate{certificate},
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.VerifiedChains) == 0 || len(state.PeerCertificates) == 0 {
				return privateRelayUnauthorized()
			}
			peerLeaf := state.PeerCertificates[0]
			if !slices.Contains(peerLeaf.DNSNames, peer.DNSName) || !slices.Contains(peerLeaf.ExtKeyUsage, peerUsage) ||
				sha256.Sum256(peerLeaf.RawSubjectPublicKeyInfo) != peer.SPKIHash {
				return privateRelayUnauthorized()
			}
			return nil
		},
	}
	if server {
		config.ClientAuth, config.ClientCAs = tls.RequireAndVerifyClientCert, roots.Clone()
		config.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			address, ok := hello.Conn.RemoteAddr().(*net.TCPAddr)
			if !ok || address.AddrPort().Addr().Unmap() != peer.Address ||
				!slices.Contains(leaf.DNSNames, hello.ServerName) {
				return nil, privateRelayUnauthorized()
			}
			return nil, nil
		}
	} else {
		config.RootCAs, config.ServerName = roots.Clone(), peer.DNSName
	}
	return config, nil
}

func privateRelayIPv4(address netip.Addr) bool {
	return address.Is4() && address.IsPrivate()
}

func privateRelayCertificate(certificate tls.Certificate, usage x509.ExtKeyUsage) (*x509.Certificate, error) {
	key, ok := certificate.PrivateKey.(crypto.Signer)
	if !ok || len(certificate.Certificate) == 0 {
		return nil, privateRelayCredentialInvalid()
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil || leaf.IsCA || !slices.Contains(leaf.ExtKeyUsage, usage) ||
		!slices.ContainsFunc(leaf.DNSNames, dnsname.Valid) {
		return nil, privateRelayCredentialInvalid()
	}
	public, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil || !bytes.Equal(public, leaf.RawSubjectPublicKeyInfo) {
		return nil, privateRelayCredentialInvalid()
	}
	return leaf, nil
}

func privateRelayCredentialInvalid() error {
	return errs.New(errs.KindValidationFailed, "private relay requires a matching certificate and key for its TLS role")
}

func privateRelayUnauthorized() error {
	return errs.New(errs.KindStateConflict, "private relay peer authentication failed")
}
