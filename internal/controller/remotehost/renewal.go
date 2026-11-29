package remotehost

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"time"

	record "github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/remoterenewal"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type RenewalRepository interface {
	Read(ctx context.Context, hostID string) (remoterenewal.Versioned, error)
	Publish(
		ctx context.Context,
		host record.VersionedHost,
		previous remoterenewal.Versioned,
		receipt remoterenewal.Receipt,
	) (bool, error)
}

type RenewalService struct {
	enrollment *Service
	repository RenewalRepository
}

func NewRenewalService(enrollment *Service, repository RenewalRepository) (*RenewalService, error) {
	if enrollment == nil || repository == nil {
		return nil, errs.New(errs.KindInternal, "remote Agent certificate renewal dependencies are unavailable")
	}
	return &RenewalService{enrollment: enrollment, repository: repository}, nil
}

// Renew stages a certificate from an active mTLS connection. The next
// connection using the returned certificate must confirm it before doing work.
func (service *RenewalService) Renew(
	ctx context.Context,
	peer tls.ConnectionState,
	csrDER []byte,
) (MachineCertificate, error) {
	current, identity, err := service.enrollment.currentPeer(ctx, peer)
	if err != nil {
		return MachineCertificate{}, err
	}
	request, err := parseCSR(csrDER)
	if err != nil {
		return MachineCertificate{}, err
	}
	if bytes.Equal(request.RawSubjectPublicKeyInfo, peer.PeerCertificates[0].RawSubjectPublicKeyInfo) {
		return MachineCertificate{}, errs.New(
			errs.KindValidationFailed,
			"remote Agent certificate renewal requires a new key",
		)
	}
	digest := sha256.Sum256(request.Raw)
	for attempt := 0; attempt < 3; attempt++ {
		result, settled, err := service.stage(ctx, current, identity, request, digest)
		if err != nil || settled {
			return result, err
		}
		current, identity, err = service.enrollment.currentPeer(ctx, peer)
		if err != nil {
			return MachineCertificate{}, err
		}
	}
	return MachineCertificate{}, staleHost()
}

func (service *RenewalService) stage(ctx context.Context, current record.VersionedHost, identity record.Identity,
	request *x509.CertificateRequest, csrDigest [32]byte,
) (MachineCertificate, bool, error) {
	previous, err := service.repository.Read(ctx, identity.HostID)
	if err != nil {
		return MachineCertificate{}, false, err
	}
	credential := current.Host.Agent
	now := service.enrollment.now().UTC()
	if !now.Before(credential.Certificate.ExpiresAt) {
		return MachineCertificate{}, false, denied()
	}
	if pending := credential.Renewal; pending != nil && now.Before(pending.ExpiresAt) {
		result, err := replayRenewal(identity, credential.Certificate.Digest, pending, previous, csrDigest, now)
		return result, true, err
	}
	der, expires, err := service.enrollment.authority.issue(identity, request, now)
	if err != nil {
		return MachineCertificate{}, false, err
	}
	commit := remoterenewal.Receipt{
		Identity: identity, ActiveDigest: credential.Certificate.Digest, CSRDigest: csrDigest,
		CertificateDER: der, ExpiresAt: expires,
	}
	settled, err := service.repository.Publish(ctx, current, previous, commit)
	if err != nil || !settled {
		return MachineCertificate{}, false, err
	}
	return MachineCertificate{Identity: identity, DER: der}, true, nil
}

func replayRenewal(identity record.Identity, active [32]byte, pending *record.CertificateCredential,
	previous remoterenewal.Versioned, csrDigest [32]byte, now time.Time,
) (MachineCertificate, error) {
	receipt := previous.Receipt
	if previous.Revision == 0 || receipt.Identity != identity || receipt.ActiveDigest != active ||
		receipt.CSRDigest != csrDigest || !receipt.ExpiresAt.Equal(pending.ExpiresAt) ||
		!activeCertificate(pending, sha256.Sum256(receipt.CertificateDER), now) {
		return MachineCertificate{}, errs.New(
			errs.KindStateConflict,
			"remote Agent already has a pending certificate replacement",
		)
	}
	return MachineCertificate{Identity: identity, DER: receipt.CertificateDER}, nil
}
