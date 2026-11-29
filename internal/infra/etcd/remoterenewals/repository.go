// Package remoterenewals persists the remote Agent certificate replay receipt.
package remoterenewals

import (
	"context"
	"crypto/sha256"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/remoterenewal"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const recordKind = "remote-renewal"

type Repository struct {
	store remotehosts.Store
	hosts *remotehosts.Repository
}

func NewRepository(store remotehosts.Store) *Repository {
	return &Repository{store: store, hosts: remotehosts.NewRepository(store)}
}

func key(hostID string) string { return "/v1/remote-renewals/" + hostID }

func (repository *Repository) Read(ctx context.Context, hostID string) (remoterenewal.Versioned, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return remoterenewal.Versioned{}, err
	}
	if err := recordcodec.ValidateID(ids.KindHost, hostID); err != nil {
		return remoterenewal.Versioned{}, err
	}
	receiptKey := key(hostID)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{receiptKey}})
	if err != nil {
		return remoterenewal.Versioned{}, err
	}
	if read == nil {
		return remoterenewal.Versioned{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	if len(read.Values) != 1 || read.ReadRevision <= 0 {
		return remoterenewal.Versioned{}, recordcodec.CorruptRecord()
	}
	value := read.Values[0]
	if value == nil {
		return remoterenewal.Versioned{}, nil
	}
	if value.Key != receiptKey || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision {
		return remoterenewal.Versioned{}, recordcodec.CorruptRecord()
	}
	receipt, err := recordcodec.Decode[remoterenewal.Receipt](value.Value, recordKind)
	if err != nil || receipt.Identity.HostID != hostID || receipt.Validate() != nil {
		return remoterenewal.Versioned{}, recordcodec.CorruptRecord()
	}
	return remoterenewal.Versioned{Receipt: receipt, Revision: value.ModRevision}, nil
}

// Publish pairs the staged Host digest with the public certificate receipt
// under exact compare-and-swap guards for both records.
func (repository *Repository) Publish(
	ctx context.Context,
	current remotehost.VersionedHost,
	previous remoterenewal.Versioned,
	receipt remoterenewal.Receipt,
) (bool, error) {
	if err := receipt.Validate(); err != nil {
		return false, err
	}
	host := current.Host
	if current.Revision <= 0 || previous.Revision < 0 ||
		(previous.Revision > 0 && previous.Receipt.Identity.HostID != host.ID) ||
		host.Agent == nil || host.Identity(host.Agent.AgentID) != receipt.Identity ||
		host.Agent.Certificate.Digest != receipt.ActiveDigest {
		return false, errs.New(errs.KindStateConflict, "remote Agent certificate renewal authority changed")
	}
	value, err := recordcodec.Encode(recordKind, receipt)
	if err != nil {
		return false, err
	}
	agent := *host.Agent
	agent.Renewal = &remotehost.CertificateCredential{
		Digest: sha256.Sum256(receipt.CertificateDER), ExpiresAt: receipt.ExpiresAt,
	}
	host.Agent = &agent
	receiptKey := key(host.ID)
	return repository.hosts.PublishOperatorChange(ctx, current, host, workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: receiptKey, ModRevision: previous.Revision}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: receiptKey, Value: value}},
	})
}
