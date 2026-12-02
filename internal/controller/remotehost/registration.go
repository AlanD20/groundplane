package remotehost

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/pem"
	"math"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	record "github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/remoteregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteregistrations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const registrationLifetime = 10 * time.Minute

type RegistrationPublisher interface {
	PublishRegistrationTicket(context.Context, record.VersionedHost, workqueue.Change) (bool, error)
	PublishOperatorChange(context.Context, record.VersionedHost, record.Host, workqueue.Change) (bool, error)
}

type RegistrationCipher interface {
	Seal(context.Context, []byte) ([]byte, error)
	Open(context.Context, []byte) ([]byte, error)
}

type RegistrationService struct {
	hosts     *Service
	tickets   *remoteregistrations.Repository
	publisher RegistrationPublisher
	cipher    RegistrationCipher
	ready     func(context.Context) error
}

type RegistrationIssue struct {
	Host      HostView
	ID        string
	ExpiresAt time.Time
	Secret    EnrollmentToken
}

type registrationMarker func(remoteregistration.Ticket) (workqueue.Change, error)

func NewRegistrationService(hosts *Service, tickets *remoteregistrations.Repository,
	publisher RegistrationPublisher, cipher RegistrationCipher, ready func(context.Context) error,
) (*RegistrationService, error) {
	if hosts == nil || tickets == nil || publisher == nil || cipher == nil || ready == nil {
		return nil, errs.New(errs.KindInternal, "Remote Agent registration dependencies are unavailable")
	}
	return &RegistrationService{hosts: hosts, tickets: tickets, publisher: publisher, cipher: cipher, ready: ready}, nil
}

func (service *RegistrationService) Issue(ctx context.Context, hostID string,
	generation uint64, key, replayID string, marker registrationMarker,
) (RegistrationIssue, error) {
	if err := service.ready(ctx); err != nil {
		return RegistrationIssue{}, err
	}
	issueKey := sha256.Sum256([]byte(key))
	for range 2 {
		issue, retry, err := service.issue(ctx, hostID, generation, issueKey, replayID, marker)
		if !retry || err != nil {
			return issue, err
		}
	}
	return RegistrationIssue{}, staleHost()
}

func (service *RegistrationService) issue(ctx context.Context, hostID string,
	generation uint64, key [32]byte, replayID string, marker registrationMarker,
) (RegistrationIssue, bool, error) {
	host, err := service.hosts.read(ctx, hostID)
	if err != nil {
		return RegistrationIssue{}, false, err
	}
	now := service.hosts.now().UTC()
	if host.Host.Generation != generation || generation == math.MaxUint64 || host.Host.Agent != nil ||
		(host.Host.Pending != nil && now.Before(host.Host.Pending.ExpiresAt)) {
		return RegistrationIssue{}, false, registrationConflict()
	}
	prior, err := service.tickets.Read(ctx, hostID)
	if err != nil {
		return RegistrationIssue{}, false, err
	}
	defer clear(prior.Ticket.ProtectedReplay)
	if prior.Revision > 0 && prior.Ticket.IssueKeyDigest == key &&
		(replayID == "" || prior.Ticket.ID == replayID) {
		if !canRevealRegistration(host, prior.Ticket, now) {
			return RegistrationIssue{}, false, registrationConflict()
		}
		issue, err := service.openRegistration(ctx, host.Host, prior.Ticket)
		return issue, false, err
	}
	if replayID != "" || marker == nil {
		return RegistrationIssue{}, false, registrationConflict()
	}
	var secret EnrollmentToken
	defer clear(secret.raw[:])
	if _, err := rand.Read(secret.raw[:]); err != nil {
		return RegistrationIssue{}, false, errs.Wrap(errs.KindInternal, err)
	}
	sealed, err := service.cipher.Seal(ctx, secret.raw[:])
	defer clear(sealed)
	if err != nil {
		return RegistrationIssue{}, false, err
	}
	ticket := remoteregistration.Ticket{
		ID: ids.NewULID(), HostID: hostID, HostRevision: host.Revision, Generation: generation,
		IssuedAt: now, ExpiresAt: now.Add(registrationLifetime), IssueKeyDigest: key,
		TokenDigest: sha256.Sum256(secret.raw[:]), ProtectedReplay: sealed,
	}
	change, err := remoteregistrations.PrepareIssue(prior, ticket)
	if err != nil {
		return RegistrationIssue{}, false, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	receipt, err := marker(ticket)
	if err != nil {
		return RegistrationIssue{}, false, err
	}
	defer keyvalue.ClearMutationValues(receipt.Mutations)
	change.Conditions = append(change.Conditions, receipt.Conditions...)
	change.Mutations = append(change.Mutations, receipt.Mutations...)
	published, err := service.publisher.PublishRegistrationTicket(ctx, host, change)
	if err != nil || !published {
		return RegistrationIssue{}, !published, err
	}
	return registrationIssue(host.Host, ticket, secret), false, nil
}

// Reveal reads the existing registration for the trusted operator without
// extending its lifetime or changing its redemption state.
func (service *RegistrationService) Reveal(ctx context.Context, hostID, ticketID string) (RegistrationIssue, error) {
	if err := service.ready(ctx); err != nil {
		return RegistrationIssue{}, err
	}
	current, err := service.tickets.Read(ctx, hostID)
	if err != nil {
		return RegistrationIssue{}, err
	}
	ticket := current.Ticket
	defer clear(ticket.ProtectedReplay)
	if current.Revision == 0 || ticket.ID != ticketID {
		return RegistrationIssue{}, registrationUnavailableForReveal()
	}
	// Read Host authority after the ticket. An unchanged issuance revision
	// establishes that the Host still matched when the ticket was observed.
	host, err := service.hosts.read(ctx, hostID)
	if err != nil {
		return RegistrationIssue{}, err
	}
	if !canRevealRegistration(host, ticket, service.hosts.now().UTC()) {
		return RegistrationIssue{}, registrationUnavailableForReveal()
	}
	return service.openRegistration(ctx, host.Host, ticket)
}

func canRevealRegistration(host record.VersionedHost, ticket remoteregistration.Ticket, now time.Time) bool {
	return host.Revision == ticket.HostRevision && host.Host.Generation == ticket.Generation &&
		host.Host.Agent == nil && (host.Host.Pending == nil || !now.Before(host.Host.Pending.ExpiresAt)) &&
		ticket.Redemption == nil && ticket.CancelledAt == nil &&
		now.Before(ticket.ExpiresAt) && len(ticket.ProtectedReplay) != 0
}

func (service *RegistrationService) openRegistration(
	ctx context.Context,
	host record.Host,
	ticket remoteregistration.Ticket,
) (RegistrationIssue, error) {
	opened, err := service.cipher.Open(ctx, ticket.ProtectedReplay)
	defer clear(opened)
	if err != nil {
		return RegistrationIssue{}, err
	}
	var secret EnrollmentToken
	defer clear(secret.raw[:])
	if len(opened) != len(secret.raw) || sha256.Sum256(opened) != ticket.TokenDigest {
		return RegistrationIssue{}, errs.New(errs.KindInternal, "Invalid protected Agent registration")
	}
	copy(secret.raw[:], opened)
	return registrationIssue(host, ticket, secret), nil
}

func registrationUnavailableForReveal() error {
	return errs.New(errs.KindStateConflict, "Remote Agent registration is no longer available to reveal")
}

func (service *RegistrationService) status(
	ctx context.Context,
	host HostView,
) (*api.RemoteHostRegistrationStatus, error) {
	if host.State == HostEnrolled {
		return nil, nil
	}
	ticket, err := service.tickets.Read(ctx, host.ID)
	if err != nil {
		return nil, err
	}
	defer clear(ticket.Ticket.ProtectedReplay)
	if ticket.Revision == 0 || ticket.Ticket.CancelledAt != nil ||
		!service.hosts.now().UTC().Before(ticket.Ticket.ExpiresAt) {
		return nil, nil
	}
	generation := ticket.Ticket.Generation
	if redemption := ticket.Ticket.Redemption; redemption != nil {
		if host.State != HostEnrolling || host.AgentID != redemption.Identity.AgentID {
			return nil, nil
		}
		generation = redemption.Identity.Generation
	}
	if host.Generation != generation {
		return nil, nil
	}
	return &api.RemoteHostRegistrationStatus{ID: ticket.Ticket.ID, ExpiresAt: ticket.Ticket.ExpiresAt}, nil
}

func registrationIssue(host record.Host, ticket remoteregistration.Ticket, secret EnrollmentToken) RegistrationIssue {
	return RegistrationIssue{Host: hostView(host), ID: ticket.ID, ExpiresAt: ticket.ExpiresAt, Secret: secret}
}

func registrationConflict() error {
	return errs.New(
		errs.KindStateConflict,
		"Agent registration is already in progress or its Host authority has changed",
	)
}

func (service *RegistrationService) Cancel(ctx context.Context, hostID, ticketID string) error {
	host, err := service.hosts.read(ctx, hostID)
	if err != nil {
		return err
	}
	ticket, err := service.tickets.Read(ctx, hostID)
	if err != nil {
		return err
	}
	defer clear(ticket.Ticket.ProtectedReplay)
	if ticket.Revision == 0 {
		return nil
	}
	if ticket.Ticket.ID != ticketID {
		return registrationConflict()
	}
	if ticket.Ticket.CancelledAt != nil {
		return nil
	}
	change, err := remoteregistrations.PrepareCancellation(ticket, service.hosts.now().UTC())
	if err != nil {
		return err
	}
	next := host.Host
	var published bool
	if next.Pending != nil && registrationCredentialMatches(next, ticket.Ticket.Redemption) {
		next.Pending = nil
		published, err = service.publisher.PublishOperatorChange(ctx, host, next, change)
	} else {
		published, err = service.publisher.PublishRegistrationTicket(ctx, host, change)
	}
	if err == nil && !published {
		return registrationConflict()
	}
	return err
}

// Redeem consumes new issuance only after durable staging of its exact CSR.
// Retries for the same token and CSR can retrieve the existing public receipt.
func (service *RegistrationService) Redeem(
	ctx context.Context,
	hostID, secret, csr string,
) (remoteregistration.Redemption, error) {
	if err := service.ready(ctx); err != nil {
		return remoteregistration.Redemption{}, err
	}
	token, err := ParseEnrollmentToken(secret)
	defer clear(token.raw[:])
	if err != nil {
		return remoteregistration.Redemption{}, denied()
	}
	digest := sha256.Sum256(token.raw[:])
	for range 2 {
		result, retry, err := service.redeem(ctx, hostID, digest, csr)
		if !retry || err != nil {
			return result, err
		}
	}
	return remoteregistration.Redemption{}, denied()
}

func (service *RegistrationService) redeem(ctx context.Context, hostID string, digest [32]byte,
	csr string,
) (remoteregistration.Redemption, bool, error) {
	current, err := service.tickets.Read(ctx, hostID)
	if err != nil {
		return remoteregistration.Redemption{}, false, concealHost(err)
	}
	defer clear(current.Ticket.ProtectedReplay)
	now := service.hosts.now().UTC()
	ticket := current.Ticket
	if current.Revision == 0 || ticket.CancelledAt != nil || !now.Before(ticket.ExpiresAt) ||
		subtle.ConstantTimeCompare(ticket.TokenDigest[:], digest[:]) != 1 {
		return remoteregistration.Redemption{}, false, denied()
	}
	host, err := service.hosts.read(ctx, hostID)
	if err != nil {
		return remoteregistration.Redemption{}, false, concealHost(err)
	}
	block, rest := pem.Decode(bytes.TrimSpace([]byte(csr)))
	if block == nil || block.Type != "CERTIFICATE REQUEST" || len(block.Headers) != 0 ||
		!bytes.HasPrefix(bytes.TrimSpace([]byte(csr)), []byte("-----BEGIN CERTIFICATE REQUEST-----")) ||
		len(bytes.TrimSpace(rest)) != 0 {
		return remoteregistration.Redemption{}, false, invalidCSR()
	}
	request, err := parseCSR(block.Bytes)
	if err != nil {
		return remoteregistration.Redemption{}, false, err
	}
	csrDigest := sha256.Sum256(block.Bytes)
	if ticket.Redemption != nil {
		if ticket.Redemption.CSRDigest != csrDigest || !registrationCredentialMatches(host.Host, ticket.Redemption) {
			return remoteregistration.Redemption{}, false, denied()
		}
		return *ticket.Redemption, false, nil
	}
	next := host.Host
	if host.Revision != ticket.HostRevision || next.Generation != ticket.Generation || next.Agent != nil ||
		(next.Pending != nil && now.Before(next.Pending.ExpiresAt)) {
		return remoteregistration.Redemption{}, false, denied()
	}
	next.Generation++
	identity := next.Identity(ids.New(ids.KindAgent))
	der, expires, err := service.hosts.authority.issue(identity, request, now)
	if err != nil {
		return remoteregistration.Redemption{}, false, err
	}
	next.Pending = &record.PendingEnrollment{
		AgentID: identity.AgentID, KeyDigest: sha256.Sum256(request.RawSubjectPublicKeyInfo),
		TokenDigest: digest, ExpiresAt: ticket.ExpiresAt,
		Certificate: &record.CertificateCredential{Digest: sha256.Sum256(der), ExpiresAt: expires},
	}
	result := remoteregistration.Redemption{Identity: identity, CSRDigest: csrDigest,
		Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))}
	change, err := remoteregistrations.PrepareRedemption(current, result, now)
	if err != nil {
		return remoteregistration.Redemption{}, false, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	published, err := service.publisher.PublishOperatorChange(ctx, host, next, change)
	return result, !published, err
}

func registrationCredentialMatches(host record.Host, result *remoteregistration.Redemption) bool {
	if result == nil || host.Identity(result.Identity.AgentID) != result.Identity {
		return false
	}
	block, _ := pem.Decode([]byte(result.Certificate))
	if block == nil {
		return false
	}
	digest := sha256.Sum256(block.Bytes)
	if host.Pending != nil {
		return host.Pending.AgentID == result.Identity.AgentID && host.Pending.Certificate != nil &&
			host.Pending.Certificate.Digest == digest
	}
	return host.Agent != nil && host.Agent.AgentID == result.Identity.AgentID && host.Agent.Certificate.Digest == digest
}
