package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const maximumRenewalCertificateBytes = 16 << 10

// RemoteCertificateRenewal authorizes the active TLS peer and stages a
// replacement signed for the same enrolled Agent.
type RemoteCertificateRenewal func(context.Context, tls.ConnectionState, []byte) (remotehost.MachineCertificate, error)

// ConfigureRemoteRenewal attaches the renewal authority before the remote
// listener starts. The local socket keeps the generated unimplemented method.
func (runtime *Runtime) ConfigureRemoteRenewal(renew RemoteCertificateRenewal) error {
	if runtime == nil || runtime.remote == nil || renew == nil || runtime.remote.renewal != nil {
		return errs.New(errs.KindInternal, "remote Agent certificate renewal configuration is invalid")
	}
	runtime.remote.renewal = renew
	return nil
}

type remoteCertificateChannel struct {
	agentpb.AgentChannelServer
	renew RemoteCertificateRenewal
}

func (channel *remoteCertificateChannel) RenewCertificate(
	ctx context.Context, request *agentpb.RenewCertificateRequest,
) (*agentpb.RenewCertificateResponse, error) {
	caller, ok := peer.FromContext(ctx)
	if !ok || caller == nil {
		return nil, status.Error(codes.Unauthenticated, "agent authentication failed")
	}
	security, ok := caller.AuthInfo.(credentials.TLSInfo)
	if !ok || !security.State.HandshakeComplete || security.State.Version < tls.VersionTLS13 ||
		len(security.State.PeerCertificates) == 0 || len(security.State.VerifiedChains) == 0 {
		return nil, status.Error(codes.Unauthenticated, "agent authentication failed")
	}
	csr := request.GetCsrDer()
	if len(csr) == 0 || len(csr) > maximumRenewalCertificateBytes {
		return nil, status.Error(codes.InvalidArgument, "agent certificate request is invalid")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	result, err := channel.renew(ctx, security.State, csr)
	if err != nil {
		return nil, renewalStatus(err)
	}
	if len(result.DER) == 0 || len(result.DER) > maximumRenewalCertificateBytes {
		return nil, status.Error(codes.Internal, "agent certificate renewal returned invalid data")
	}
	return &agentpb.RenewCertificateResponse{CertificateDer: result.DER}, nil
}

func renewalStatus(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	kind, _ := errs.KindOf(err)
	switch kind {
	case errs.KindRequestForbidden, errs.KindRequestNotFound:
		return status.Error(codes.Unauthenticated, "agent authentication failed")
	case errs.KindValidationFailed:
		return status.Error(codes.InvalidArgument, "agent certificate request is invalid")
	case errs.KindStateConflict:
		return status.Error(codes.FailedPrecondition, "agent certificate renewal state changed")
	case errs.KindStorageUnavailable:
		return status.Error(codes.Unavailable, "agent certificate renewal is unavailable")
	default:
		return status.Error(codes.Internal, "agent certificate renewal failed")
	}
}
