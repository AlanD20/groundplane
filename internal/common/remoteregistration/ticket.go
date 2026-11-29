// Package remoteregistration defines the durable one-use remote Agent registration ticket.
package remoteregistration

import (
	"math"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/oklog/ulid/v2"
)

const MaximumLifetime = 15 * time.Minute

// Ticket is separate from the deployed Host record. HostRevision and Generation
// describe the Host at issuance, before the new Agent has an identity.
type Ticket struct {
	ID              string      `json:"id"`
	HostID          string      `json:"host_id"`
	HostRevision    int64       `json:"host_revision"`
	Generation      uint64      `json:"generation"`
	IssuedAt        time.Time   `json:"issued_at"`
	ExpiresAt       time.Time   `json:"expires_at"`
	IssueKeyDigest  [32]byte    `json:"issue_key_digest"`
	TokenDigest     [32]byte    `json:"token_digest"`
	ProtectedReplay []byte      `json:"protected_replay,omitempty"`
	Redemption      *Redemption `json:"redemption,omitempty"`
	CancelledAt     *time.Time  `json:"cancelled_at,omitempty"`
}

// Redemption keeps the public response for exact-CSR retry. ProtectedReplay
// is removed once the ticket has a redemption, while its token digest still
// authenticates a retry until expiration.
type Redemption struct {
	Identity    remotehost.Identity `json:"identity"`
	CSRDigest   [32]byte            `json:"csr_digest"`
	Certificate string              `json:"certificate"`
}

type Versioned struct {
	Ticket   Ticket
	Revision int64
}

func (ticket Ticket) Validate() error {
	if !validTicketID(ticket.ID) || ids.Validate(ids.KindHost, ticket.HostID) != nil || ticket.HostRevision <= 0 ||
		ticket.Generation == math.MaxUint64 || ticket.IssuedAt.IsZero() || !ticket.ExpiresAt.After(ticket.IssuedAt) ||
		ticket.ExpiresAt.Sub(ticket.IssuedAt) > MaximumLifetime || ticket.IssueKeyDigest == [32]byte{} {
		return errs.New(errs.KindValidationFailed, "remote Agent registration ticket is invalid")
	}
	if ticket.CancelledAt != nil {
		if ticket.CancelledAt.Before(ticket.IssuedAt) || ticket.TokenDigest != [32]byte{} ||
			len(ticket.ProtectedReplay) != 0 || ticket.Redemption != nil {
			return errs.New(errs.KindValidationFailed, "cancelled remote Agent registration ticket is invalid")
		}
		return nil
	}
	if ticket.TokenDigest == [32]byte{} || len(ticket.ProtectedReplay) > 4096 {
		return errs.New(errs.KindValidationFailed, "remote Agent registration token state is invalid")
	}
	if result := ticket.Redemption; result != nil &&
		(!result.Identity.Valid() || result.Identity.HostID != ticket.HostID ||
			result.Identity.Generation != ticket.Generation+1 || result.CSRDigest == [32]byte{} ||
			len(result.Certificate) == 0 || len(result.Certificate) > 16<<10 || len(ticket.ProtectedReplay) != 0) {
		return errs.New(errs.KindValidationFailed, "remote Agent registration redemption is invalid")
	}
	return nil
}

func validTicketID(id string) bool {
	if len(id) != 26 || id != strings.ToUpper(id) {
		return false
	}
	_, err := ulid.ParseStrict(id)
	return err == nil
}
