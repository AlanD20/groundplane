package agent

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc"
)

const (
	remoteRenewalWindow    = 6 * time.Hour
	remoteRenewalRetry     = time.Minute
	remoteRenewalTimeout   = 10 * time.Second
	remoteCertificateLimit = 16 << 10
)

// SelectedRemoteCertificate chooses the durable rotated pair, if it exists.
// A corrupt or unreadable state never authorizes using an older certificate.
func SelectedRemoteCertificate(stateDirectory string, identity remotehost.Identity,
	bootstrap func() (tls.Certificate, error),
) (tls.Certificate, error) {
	store := remoteCertificateStore{directory: stateDirectory, identity: identity}
	state, err := store.read()
	if err != nil {
		return tls.Certificate{}, err
	}
	defer state.destroy()
	if state.Active == nil {
		if bootstrap == nil {
			return tls.Certificate{}, invalidRemoteCertificateState()
		}
		return bootstrap()
	}
	return state.Active.keyPair()
}

func (pair remoteCertificatePair) keyPair() (tls.Certificate, error) {
	if len(pair.Seed) != ed25519.SeedSize || len(pair.Certificate) == 0 ||
		len(pair.Certificate) > remoteCertificateLimit {
		return tls.Certificate{}, invalidRemoteCertificateState()
	}
	leaf, err := x509.ParseCertificate(pair.Certificate)
	if err != nil {
		return tls.Certificate{}, invalidRemoteCertificateState()
	}
	return tls.Certificate{
		Certificate: [][]byte{pair.Certificate},
		PrivateKey:  ed25519.NewKeyFromSeed(pair.Seed),
		Leaf:        leaf,
	}, nil
}

type remoteCertificateRenewal struct {
	remote    RemoteChannel
	store     remoteCertificateStore
	nextCheck time.Time
}

type remoteAgentConnection struct {
	*grpc.ClientConn
	credentialMu sync.Mutex
	renewal      *remoteCertificateRenewal
	certificate  [sha256.Size]byte
}

type sessionCertificateRenewal interface {
	dueCertificate(*slog.Logger) *x509.Certificate
	rotate(context.Context, *x509.Certificate, *slog.Logger) bool
}

// dueRemoteCertificateRenewal is called only by the session receive loop.
func dueRemoteCertificateRenewal(connection io.Closer, logger *slog.Logger,
) (sessionCertificateRenewal, *x509.Certificate) {
	renewal, ok := connection.(sessionCertificateRenewal)
	if !ok {
		return nil, nil
	}
	leaf := renewal.dueCertificate(logger)
	if leaf == nil {
		return nil, nil
	}
	return renewal, leaf
}

func (connection *remoteAgentConnection) dueCertificate(logger *slog.Logger) *x509.Certificate {
	renewal := connection.renewal
	now := time.Now()
	if now.Before(renewal.nextCheck) {
		return nil
	}
	renewal.nextCheck = now.Add(remoteRenewalRetry)
	current, err := renewal.remote.currentCertificate()
	if err != nil {
		logger.Warn("remote Agent certificate state could not be read for renewal")
		return nil
	}
	leaf, err := x509.ParseCertificate(current.Certificate[0])
	if err != nil || time.Until(leaf.NotAfter) > remoteRenewalWindow {
		return nil
	}
	if !renewal.remote.EnrollmentAuthority.NotAfter.After(leaf.NotAfter) {
		logger.Warn("remote Agent certificate renewal requires a current enrollment authority")
		return nil
	}
	return leaf
}

func (connection *remoteAgentConnection) rotate(
	ctx context.Context,
	current *x509.Certificate,
	logger *slog.Logger,
) bool {
	connection.credentialMu.Lock()
	defer connection.credentialMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, remoteRenewalTimeout)
	defer cancel()
	err := connection.renewal.renew(ctx, current.NotAfter, func(ctx context.Context, csr []byte) ([]byte, error) {
		client := agentpb.NewAgentChannelClient(connection.ClientConn)
		response, err := client.RenewCertificate(ctx, &agentpb.RenewCertificateRequest{CsrDer: csr})
		return response.GetCertificateDer(), err
	})
	if err != nil {
		logger.WarnContext(ctx, "remote Agent certificate renewal did not finish; retrying at idle")
		return false
	}
	return true
}

func (renewal *remoteCertificateRenewal) renew(ctx context.Context, previousExpiry time.Time,
	certify func(context.Context, []byte) ([]byte, error),
) error {
	state, err := renewal.store.read()
	if err != nil {
		return err
	}
	defer func() { state.destroy() }()
	if state.Pending == nil {
		state.Pending, err = newRemoteCertificateCSR()
		if err != nil {
			return err
		}
		if err := renewal.store.write(ctx, state); err != nil {
			return err
		}
	}
	if err := state.Pending.validate(); err != nil {
		return err
	}
	der, err := certify(ctx, state.Pending.DER)
	if err != nil {
		return err
	}
	pair := remoteCertificatePair{Seed: state.Pending.Seed, Certificate: der}
	credential, err := pair.keyPair()
	if err != nil {
		return err
	}
	defer clear(credential.PrivateKey.(ed25519.PrivateKey))
	if err := VerifyRemoteCredential(credential, renewal.remote.EnrollmentAuthority, renewal.remote.Identity); err != nil {
		return err
	}
	if !credential.Leaf.NotAfter.After(previousExpiry) {
		return errs.New(errs.KindStateConflict, "remote Agent replacement certificate does not extend its validity")
	}
	return renewal.store.write(ctx, remoteCertificateState{Identity: state.Identity, Active: &pair})
}

func newRemoteCertificateCSR() (*remoteCertificateCSR, error) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(key)
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return &remoteCertificateCSR{Seed: key.Seed(), DER: der}, nil
}

func (request remoteCertificateCSR) validate() error {
	if len(request.Seed) != ed25519.SeedSize || len(request.DER) == 0 || len(request.DER) > remoteCertificateLimit {
		return invalidRemoteCertificateState()
	}
	csr, err := x509.ParseCertificateRequest(request.DER)
	if err != nil || csr.CheckSignature() != nil {
		return invalidRemoteCertificateState()
	}
	key := ed25519.NewKeyFromSeed(request.Seed)
	defer clear(key)
	public, ok := csr.PublicKey.(ed25519.PublicKey)
	if !ok || !bytes.Equal(public, key[ed25519.SeedSize:]) {
		return invalidRemoteCertificateState()
	}
	return nil
}
