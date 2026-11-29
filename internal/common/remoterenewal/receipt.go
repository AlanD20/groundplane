// Package remoterenewal defines the durable receipt for a staged remote Agent certificate.
package remoterenewal

import (
	"crypto/sha256"
	"crypto/x509"
	"time"

	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Receipt contains only public information. The active certificate digest
// fences replay to the certificate that authorized the signed CSR.
type Receipt struct {
	Identity       remotehost.Identity `json:"identity"`
	ActiveDigest   [32]byte            `json:"active_digest"`
	CSRDigest      [32]byte            `json:"csr_digest"`
	CertificateDER []byte              `json:"certificate_der"`
	ExpiresAt      time.Time           `json:"expires_at"`
}

type Versioned struct {
	Receipt  Receipt
	Revision int64
}

func (receipt Receipt) Validate() error {
	if !receipt.Identity.Valid() || receipt.ActiveDigest == [32]byte{} || receipt.CSRDigest == [32]byte{} ||
		len(receipt.CertificateDER) == 0 || len(receipt.CertificateDER) > 16<<10 {
		return invalidReceipt()
	}
	leaf, err := x509.ParseCertificate(receipt.CertificateDER)
	if err != nil || !receipt.ExpiresAt.Equal(leaf.NotAfter) {
		return invalidReceipt()
	}
	identity, ok := remotehost.CertificateIdentity(leaf)
	if !ok || identity != receipt.Identity || sha256.Sum256(receipt.CertificateDER) == receipt.ActiveDigest {
		return invalidReceipt()
	}
	return nil
}

func invalidReceipt() error {
	return errs.New(errs.KindValidationFailed, "remote Agent certificate renewal receipt is invalid")
}
