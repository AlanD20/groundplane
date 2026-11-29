package remoteregistrations_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sync"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/remoteregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteregistrations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PKG-02 (remote registration): a competing CSR or stale cancellation cannot
// detach ticket consumption from the real Host credential record update.
func TestRegistrationCASFencesCompetingCSRsAndCancellation(t *testing.T) {
	store := &transactionStore{revision: 1, records: make(map[string]keyvalue.KeyValue)}
	hosts := remotehosts.NewRepository(store)
	tickets := remoteregistrations.NewRepository(store)
	hostID := ids.New(ids.KindHost)
	if applied, err := hosts.PublishOperatorChange(t.Context(), remotehost.VersionedHost{},
		remotehost.Host{ID: hostID, Name: "test-agent"}, workqueue.Change{}); err != nil || !applied {
		t.Fatalf("create test Host: applied=%v err=%v", applied, err)
	}
	host, err := hosts.ReadHost(t.Context(), hostID)
	if err != nil {
		t.Fatal(err)
	}
	before, err := tickets.Read(t.Context(), hostID)
	if err != nil || before.Revision != 0 {
		t.Fatalf("initial ticket read = %+v, %v", before, err)
	}
	now := time.Now().UTC()
	ticket := remoteregistration.Ticket{
		ID: ids.NewULID(), HostID: hostID, HostRevision: host.Revision,
		IssuedAt: now, ExpiresAt: now.Add(remoteregistration.MaximumLifetime),
		IssueKeyDigest: sha256.Sum256([]byte("fixture issue key")),
		TokenDigest:    sha256.Sum256([]byte("fixture token")), ProtectedReplay: []byte("test sealed value"),
	}
	issue, err := remoteregistrations.PrepareIssue(before, ticket)
	if err != nil {
		t.Fatal(err)
	}
	issue.Conditions = append(
		issue.Conditions,
		keyvalue.Condition{Key: remotehosts.Key(hostID), ModRevision: host.Revision},
	)
	issued, err := store.Transact(t.Context(), issue.Conditions, issue.Mutations)
	if err != nil || !issued.Succeeded {
		t.Fatalf("issue succeeded = %t, %v", issued.Succeeded, err)
	}
	current, err := tickets.Read(t.Context(), hostID)
	if err != nil {
		t.Fatal(err)
	}
	cancelledAt := now.Add(time.Minute)
	staleCancel, err := remoteregistrations.PrepareCancellation(current, cancelledAt)
	if err != nil {
		t.Fatal(err)
	}
	var contenders [2]remoteregistration.Redemption
	for index, certificate := range []string{"fixture certificate A", "fixture certificate B"} {
		contenders[index] = remoteregistration.Redemption{
			Identity:  remotehost.Identity{HostID: hostID, AgentID: ids.New(ids.KindAgent), Generation: 1},
			CSRDigest: sha256.Sum256([]byte(certificate)), Certificate: certificate,
		}
	}
	if _, err := remoteregistrations.PrepareRedemption(current, contenders[0], ticket.ExpiresAt); err == nil {
		t.Fatal("prepared redemption at the expiration boundary")
	}
	type result struct {
		ok  bool
		err error
	}
	results := make(chan result, len(contenders))
	for _, contender := range contenders {
		change, err := remoteregistrations.PrepareRedemption(current, contender, now)
		if err != nil {
			t.Fatal(err)
		}
		next := host.Host
		next.Generation++
		next.Pending = &remotehost.PendingEnrollment{
			AgentID: contender.Identity.AgentID, TokenDigest: ticket.TokenDigest,
			KeyDigest: contender.CSRDigest, ExpiresAt: ticket.ExpiresAt,
			Certificate: &remotehost.CertificateCredential{
				Digest: sha256.Sum256([]byte(contender.Certificate)), ExpiresAt: now.Add(time.Hour),
			},
		}
		go func() {
			ok, err := hosts.PublishOperatorChange(t.Context(), host, next, change)
			results <- result{ok, err}
		}()
	}
	var successes int
	for range contenders {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.ok {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("successful competing redemptions = %d, want 1", successes)
	}
	stale, err := store.Transact(t.Context(), staleCancel.Conditions, staleCancel.Mutations)
	if err != nil || stale.Succeeded {
		t.Fatalf("stale cancel succeeded = %t, %v", stale.Succeeded, err)
	}
	current, err = tickets.Read(t.Context(), hostID)
	if err != nil {
		t.Fatal(err)
	}
	host, err = hosts.ReadHost(t.Context(), hostID)
	if err != nil {
		t.Fatal(err)
	}
	redemption, pending := current.Ticket.Redemption, host.Host.Pending
	if redemption == nil || pending == nil || redemption.Identity.AgentID != pending.AgentID ||
		sha256.Sum256([]byte(redemption.Certificate)) != pending.Certificate.Digest ||
		current.Revision != host.Revision || current.Ticket.ProtectedReplay != nil {
		t.Fatal("the Host credential and one-use receipt did not settle at the same revision")
	}
	cancel, err := remoteregistrations.PrepareCancellation(current, cancelledAt)
	if err != nil {
		t.Fatal(err)
	}
	next := host.Host
	next.Pending = nil
	if ok, err := hosts.PublishOperatorChange(t.Context(), host, next, cancel); err != nil || !ok {
		t.Fatalf("cancel succeeded = %t, %v", ok, err)
	}
	latest, err := hosts.ReadHost(t.Context(), hostID)
	if err != nil || latest.Host.Pending != nil || latest.Host.Generation != host.Host.Generation {
		t.Fatalf("cancelled Host = %+v, %v", latest, err)
	}
	current, err = tickets.Read(t.Context(), hostID)
	if err != nil || current.Revision != latest.Revision || current.Ticket.CancelledAt == nil ||
		!current.Ticket.CancelledAt.Equal(cancelledAt) || current.Ticket.IssueKeyDigest != ticket.IssueKeyDigest ||
		current.Ticket.TokenDigest != [32]byte{} || current.Ticket.ProtectedReplay != nil || current.Ticket.Redemption != nil {
		t.Fatal("cancellation did not atomically retain the issuance tombstone and remove credentials")
	}
	if _, err := remoteregistrations.PrepareRedemption(current, *redemption, cancelledAt); err == nil {
		t.Fatal("prepared redemption of cancelled ticket")
	}
	newTicket := ticket
	newTicket.ID = ids.NewULID()
	newTicket.IssuedAt, newTicket.ExpiresAt = cancelledAt, cancelledAt.Add(remoteregistration.MaximumLifetime)
	newTicket.HostRevision, newTicket.Generation = latest.Revision, latest.Host.Generation
	if _, err := remoteregistrations.PrepareIssue(current, newTicket); err == nil {
		t.Fatal("reissued a cancelled ticket with the same issuance key")
	}
	newTicket.IssueKeyDigest = sha256.Sum256([]byte("new issue key"))
	replacement, err := remoteregistrations.PrepareIssue(current, newTicket)
	if err != nil {
		t.Fatal(err)
	}
	replacement.Conditions = append(
		replacement.Conditions,
		keyvalue.Condition{Key: remotehosts.Key(hostID), ModRevision: latest.Revision},
	)
	replaced, err := store.Transact(t.Context(), replacement.Conditions, replacement.Mutations)
	if err != nil || !replaced.Succeeded {
		t.Fatalf("new registration after cancellation succeeded = %t, %v", replaced.Succeeded, err)
	}
}

type transactionStore struct {
	mu       sync.Mutex
	revision int64
	records  map[string]keyvalue.KeyValue
}

func (store *transactionStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	result := &keyvalue.GetManyResult{
		Values:       make([]*keyvalue.KeyValue, len(request.Keys)),
		ReadRevision: store.revision,
	}
	for index, key := range request.Keys {
		if value, exists := store.records[key]; exists {
			value.Value = bytes.Clone(value.Value)
			result.Values[index] = &value
		}
	}
	return result, nil
}

func (store *transactionStore) Transact(_ context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, condition := range conditions {
		if store.records[condition.Key].ModRevision != condition.ModRevision {
			return keyvalue.TransactionResult{}, nil
		}
	}
	store.revision++
	for _, mutation := range mutations {
		if mutation.Type == keyvalue.MutationDelete {
			delete(store.records, mutation.Key)
		} else {
			store.records[mutation.Key] = keyvalue.KeyValue{
				Key: mutation.Key, Value: bytes.Clone(mutation.Value), ModRevision: store.revision,
			}
		}
	}
	return keyvalue.TransactionResult{Succeeded: true}, nil
}
