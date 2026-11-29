package transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"testing"

	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func TestRenewalIsOnlyForwardedFromVerifiedRemoteTLS(t *testing.T) {
	ctx := t.Context()
	csr := []byte("replacement request")
	der := []byte("issued certificate")
	leaf := &x509.Certificate{}
	verified := tls.ConnectionState{
		Version: tls.VersionTLS13, HandshakeComplete: true,
		PeerCertificates: []*x509.Certificate{leaf}, VerifiedChains: [][]*x509.Certificate{{leaf}},
	}
	remoteContext := peer.NewContext(ctx, &peer.Peer{AuthInfo: credentials.TLSInfo{State: verified}})
	var calls int
	channel := &remoteCertificateChannel{
		renew: func(ctx context.Context, actual tls.ConnectionState, input []byte) (remotehost.MachineCertificate, error) {
			calls++
			if _, bounded := ctx.Deadline(); !bounded || actual.PeerCertificates[0] != leaf ||
				!bytes.Equal(input, csr) {
				t.Fatal("renewal changed or lost the credential or request")
			}
			return remotehost.MachineCertificate{DER: der}, nil
		},
	}
	request := &agentpb.RenewCertificateRequest{CsrDer: csr}
	var local agentchannel.Server
	if _, err := local.RenewCertificate(remoteContext, request); status.Code(err) != codes.Unimplemented {
		t.Fatalf("local Agent socket renewal = %v", err)
	}
	if _, err := channel.RenewCertificate(ctx, request); status.Code(err) != codes.Unauthenticated || calls != 0 {
		t.Fatalf("renewal without TLS was forwarded: %v, %d calls", err, calls)
	}
	unverified := verified
	unverified.VerifiedChains = nil
	unverifiedContext := peer.NewContext(ctx, &peer.Peer{AuthInfo: credentials.TLSInfo{State: unverified}})
	if _, err := channel.RenewCertificate(unverifiedContext, request); status.Code(err) != codes.Unauthenticated ||
		calls != 0 {
		t.Fatalf("renewal with an unverified peer was forwarded: %v, %d calls", err, calls)
	}
	oversized := &agentpb.RenewCertificateRequest{CsrDer: make([]byte, maximumRenewalCertificateBytes+1)}
	if _, err := channel.RenewCertificate(remoteContext, oversized); status.Code(err) != codes.InvalidArgument ||
		calls != 0 {
		t.Fatalf("oversized renewal was forwarded: %v, %d calls", err, calls)
	}
	response, err := channel.RenewCertificate(remoteContext, request)
	if err != nil || !bytes.Equal(response.GetCertificateDer(), der) || calls != 1 {
		t.Fatalf("verified remote renewal did not return the issued certificate: %v, %d calls", err, calls)
	}
	channel.renew = func(context.Context, tls.ConnectionState, []byte) (remotehost.MachineCertificate, error) {
		return remotehost.MachineCertificate{}, errs.New(errs.KindRequestForbidden, "private authority detail")
	}
	if _, err := channel.RenewCertificate(remoteContext, request); status.Code(err) != codes.Unauthenticated ||
		status.Convert(err).Message() != "agent authentication failed" {
		t.Fatalf("denied renewal was not concealed: %v", err)
	}
}
