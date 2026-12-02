package remotehost

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	record "github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Service struct {
	repository Repository
	authority  *Authority
	now        func() time.Time
}

func New(repository Repository, authority *Authority) (*Service, error) {
	if repository == nil || authority == nil {
		return nil, errs.New(errs.KindInternal, "Remote Host enrollment dependencies are unavailable")
	}
	return &Service{repository: repository, authority: authority, now: time.Now}, nil
}

func (service *Service) ClientRoots() *x509.CertPool { return service.authority.ClientRoots() }

func (service *Service) Show(ctx context.Context, hostID string) (HostView, error) {
	current, err := service.read(ctx, hostID)
	if err != nil {
		return HostView{}, err
	}
	return hostView(current.Host), nil
}

// EnrollmentToken is opaque to ordinary formatting. Only explicit registration
// responses expose its bootstrap value to the trusted operator.
type EnrollmentToken struct{ raw [32]byte }

func (token EnrollmentToken) String() string   { return "[redacted]" }
func (token EnrollmentToken) GoString() string { return token.String() }

func (token EnrollmentToken) BootstrapValue() string {
	return base64.RawURLEncoding.EncodeToString(token.raw[:])
}

func ParseEnrollmentToken(value string) (EnrollmentToken, error) {
	var token EnrollmentToken
	encoding := base64.RawURLEncoding.Strict()
	if len(value) != encoding.EncodedLen(len(token.raw)) {
		return EnrollmentToken{}, denied()
	}
	count, err := encoding.Decode(token.raw[:], []byte(value))
	if err != nil || count != len(token.raw) || token.raw == [32]byte{} {
		return EnrollmentToken{}, denied()
	}
	return token, nil
}

// MachineCertificate is returned only to the protected machine enrollment or
// renewal connection. The caller retains its private key and confirms the
// certificate from a new client-authenticated TLS session before it can work.
type MachineCertificate struct {
	Identity record.Identity
	DER      []byte `json:"-"`
}

func (service *Service) read(ctx context.Context, hostID string) (record.VersionedHost, error) {
	if ids.Validate(ids.KindHost, hostID) != nil {
		return record.VersionedHost{}, errs.New(errs.KindValidationFailed, "Remote Host id is invalid")
	}
	current, err := service.repository.ReadHost(ctx, hostID)
	if err != nil {
		return record.VersionedHost{}, err
	}
	if current.Revision <= 0 || current.Host.ID != hostID || current.Host.Validate() != nil {
		return record.VersionedHost{}, errs.New(errs.KindInternal, "Remote Host record is invalid")
	}
	return current, nil
}

func (service *Service) save(ctx context.Context, current record.VersionedHost, next record.Host) error {
	if err := next.Validate(); err != nil {
		return err
	}
	updated, err := service.repository.UpdateHost(ctx, current.Revision, next)
	if err != nil {
		return err
	}
	if !updated {
		return staleHost()
	}
	return nil
}

func staleHost() error {
	return errs.New(errs.KindStateConflict, "Remote Host enrollment changed concurrently")
}
