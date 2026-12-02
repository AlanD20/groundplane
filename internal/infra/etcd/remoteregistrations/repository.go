// Package remoteregistrations persists remote Agent registration tickets and
// prepares their changes for atomic publication with Host authority.
package remoteregistrations

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remoteregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const recordKind = "remote-registration"

type Reader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

type Repository struct {
	reader Reader
}

func NewRepository(reader Reader) *Repository {
	return &Repository{reader: reader}
}

func key(hostID string) string { return "/v1/remote-registrations/" + hostID }

// RemoveTicket must publish alongside removal of the exact Host revision.
// Issuance and redemption both compare that authority before writing a ticket.
func RemoveTicket(hostID string) keyvalue.Mutation {
	return keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key(hostID)}
}

// Read returns a zero revision for an absent ticket. Callers use its exact
// revision to fence subsequent writes and join Host state in the transaction.
func (repository *Repository) Read(ctx context.Context, hostID string) (remoteregistration.Versioned, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return remoteregistration.Versioned{}, err
	}
	if err := recordcodec.ValidateID(ids.KindHost, hostID); err != nil {
		return remoteregistration.Versioned{}, err
	}
	recordKey := key(hostID)
	read, err := repository.reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{recordKey}})
	if err != nil {
		return remoteregistration.Versioned{}, err
	}
	if read == nil {
		return remoteregistration.Versioned{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	if len(read.Values) != 1 || read.ReadRevision <= 0 {
		return remoteregistration.Versioned{}, recordcodec.CorruptRecord()
	}
	value := read.Values[0]
	if value == nil {
		return remoteregistration.Versioned{}, nil
	}
	if value.Key != recordKey || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision {
		return remoteregistration.Versioned{}, recordcodec.CorruptRecord()
	}
	ticket, err := recordcodec.Decode[remoteregistration.Ticket](value.Value, recordKind)
	if err != nil || ticket.HostID != hostID || ticket.Validate() != nil {
		clear(ticket.ProtectedReplay)
		return remoteregistration.Versioned{}, recordcodec.CorruptRecord()
	}
	return remoteregistration.Versioned{Ticket: ticket, Revision: value.ModRevision}, nil
}

// PrepareIssue allows replacement of an expired or cancelled ticket using a
// fresh issuance key. The caller must join the exact Host revision and any
// issuance receipt to this change.
func PrepareIssue(previous remoteregistration.Versioned, ticket remoteregistration.Ticket) (workqueue.Change, error) {
	if ticket.Redemption != nil || ticket.CancelledAt != nil || previous.Revision < 0 {
		return workqueue.Change{}, conflict()
	}
	if previous.Revision > 0 {
		prior := previous.Ticket
		replaceAfter := prior.ExpiresAt
		if prior.CancelledAt != nil {
			replaceAfter = *prior.CancelledAt
		}
		if prior.HostID != ticket.HostID || prior.ID == ticket.ID || prior.IssueKeyDigest == ticket.IssueKeyDigest ||
			ticket.IssuedAt.Before(replaceAfter) {
			return workqueue.Change{}, conflict()
		}
	}
	return preparePut(previous.Revision, ticket)
}

// PrepareRedemption consumes the ticket on the transaction that stages the
// matching Host.Pending certificate. The caller verifies the token and CSR and
// publishes the Host change and receipt in the same transaction.
func PrepareRedemption(previous remoteregistration.Versioned, result remoteregistration.Redemption,
	at time.Time,
) (workqueue.Change, error) {
	ticket := previous.Ticket
	if previous.Revision <= 0 || ticket.CancelledAt != nil || ticket.Redemption != nil ||
		at.Before(ticket.IssuedAt) || !at.Before(ticket.ExpiresAt) {
		return workqueue.Change{}, conflict()
	}
	ticket.ProtectedReplay = nil
	ticket.Redemption = &result
	return preparePut(previous.Revision, ticket)
}

// PrepareCancellation records cancellation and strips all credentials. If it has already
// staged a pending credential, the caller also revokes that exact credential
// under its Host revision in the same transaction.
func PrepareCancellation(previous remoteregistration.Versioned, now time.Time) (workqueue.Change, error) {
	ticket := previous.Ticket
	if previous.Revision <= 0 || ticket.CancelledAt != nil || ticket.Validate() != nil {
		return workqueue.Change{}, conflict()
	}
	ticket.CancelledAt = &now
	ticket.TokenDigest = [32]byte{}
	ticket.ProtectedReplay = nil
	ticket.Redemption = nil
	return preparePut(previous.Revision, ticket)
}

func preparePut(revision int64, ticket remoteregistration.Ticket) (workqueue.Change, error) {
	if err := ticket.Validate(); err != nil {
		return workqueue.Change{}, err
	}
	value, err := recordcodec.Encode(recordKind, ticket)
	if err != nil {
		return workqueue.Change{}, err
	}
	recordKey := key(ticket.HostID)
	return workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: recordKey, ModRevision: revision}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: recordKey, Value: value}},
	}, nil
}

func conflict() error {
	return errs.New(errs.KindStateConflict, "remote Agent registration changed, expired, or has already been used")
}
