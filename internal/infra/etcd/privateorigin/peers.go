package privateorigin

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const peerKind = "private-origin-peer"

// Peer stores only the exact public data-plane identity for one remote Host
// enrollment. Agent process replacement and ordinary credential renewal do
// not change the enrollment identity. Private key and trust stay on the Host.
type Peer struct {
	Enrollment remotehost.Identity `json:"enrollment"`
	Address    netip.AddrPort      `json:"address"`
	DNSName    string              `json:"dns_name"`
	SPKI       [32]byte            `json:"spki"`
}

func PeerKey(hostID string) string { return "/v1/private-origin-peers/" + hostID }

func (peer Peer) Validate() error {
	if !peer.Enrollment.Valid() || !peer.Address.Addr().Is4() || !peer.Address.Addr().IsPrivate() ||
		peer.Address.Port() != ingressexecution.PrivateRelayPort || !dnsname.Valid(peer.DNSName) ||
		peer.SPKI == [32]byte{} {
		return errs.New(
			errs.KindValidationFailed,
			"private origin requires an exact enrolled Host and private TLS peer",
		)
	}
	return nil
}

// ReadPeer captures public origin authority together with its ownership
// guards at an already selected revision. Missing or stale enrollment never
// supplies a usable data-plane origin.
func ReadPeer(ctx context.Context, reader hostbindings.Reader, hostID string, readRevision int64,
) (keyvalue.Versioned[Peer], []keyvalue.Condition, error) {
	var empty keyvalue.Versioned[Peer]
	peer, err := readPeerRecord(ctx, reader, hostID, readRevision)
	if err != nil {
		return empty, nil, err
	}
	if peer.Revision == 0 {
		return empty, nil, errs.New(errs.KindRequestNotFound, "private origin peer is not registered for this Host")
	}
	_, guards, err := peerEnrollment(ctx, reader, peer.Record.Enrollment, readRevision)
	if err != nil {
		return empty, nil, err
	}
	return peer, append(guards, keyvalue.Condition{Key: PeerKey(hostID), ModRevision: peer.Revision}), nil
}

// PreparePeer captures an enrolled Agent's public data-plane registration.
// The caller joins the returned CAS to its native authority transaction.
func PreparePeer(ctx context.Context, reader hostbindings.Reader, authorization remotehost.Authorization,
	peer Peer, readRevision int64,
) (workqueue.Change, error) {
	if err := peer.Validate(); err != nil {
		return workqueue.Change{}, err
	}
	if authorization.Identity != peer.Enrollment || authorization.HostRevision <= 0 {
		return workqueue.Change{}, conflict()
	}
	hostID := peer.Enrollment.HostID
	previous, err := readPeerRecord(ctx, reader, hostID, readRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	hostRevision, guards, err := peerEnrollment(ctx, reader, peer.Enrollment, readRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if hostRevision != authorization.HostRevision {
		return workqueue.Change{}, conflict()
	}
	state, err := ReadState(ctx, reader, hostID, readRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := PeerKey(hostID)
	authority := workqueue.Change{Conditions: guards}
	if previous.Revision > 0 && previous.Record == peer {
		authority.Conditions = append(authority.Conditions,
			keyvalue.Condition{Key: key, ModRevision: previous.Revision},
			keyvalue.Condition{Key: StateKey(hostID), ModRevision: state.Revision},
		)
		return authority, nil
	}
	if (state.Record.PendingTaskID != "" || state.Record.Applied != nil) &&
		!keepsServingPeer(previous, state.Record.Applied, peer) {
		return workqueue.Change{}, conflict()
	}
	change, err := put(key, peerKind, peer, previous.Revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	return join(authority, change, StateGuard(state))
}

func keepsServingPeer(previous keyvalue.Versioned[Peer], applied *Publication, next Peer) bool {
	prior := previous.Record
	return previous.Revision > 0 && prior.Enrollment.HostID == next.Enrollment.HostID &&
		prior.Enrollment.Generation < next.Enrollment.Generation && prior.Address == next.Address &&
		prior.DNSName == next.DNSName && prior.SPKI == next.SPKI &&
		(applied == nil || applied.OriginAddress == next.Address && applied.OriginName == next.DNSName &&
			applied.OriginSPKI == next.SPKI)
}

func readPeerRecord(ctx context.Context, reader hostbindings.Reader, hostID string, readRevision int64,
) (keyvalue.Versioned[Peer], error) {
	var empty keyvalue.Versioned[Peer]
	if ids.Validate(ids.KindHost, hostID) != nil || readRevision <= 0 {
		return empty, errs.New(
			errs.KindValidationFailed,
			"private origin peer requires an exact Host and read revision",
		)
	}
	peer, err := read[Peer](ctx, reader, PeerKey(hostID), peerKind, readRevision)
	if err != nil {
		return empty, err
	}
	if peer.Revision != 0 && (peer.Record.Enrollment.HostID != hostID || peer.Record.Validate() != nil) {
		return empty, recordcodec.CorruptRecord()
	}
	return peer, nil
}

func peerEnrollment(ctx context.Context, reader hostbindings.Reader, identity remotehost.Identity, readRevision int64,
) (int64, []keyvalue.Condition, error) {
	key := remotehosts.Key(identity.HostID)
	result, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: readRevision})
	if err != nil {
		return 0, nil, err
	}
	if result == nil {
		return 0, nil, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(result.Values)
	if result.ReadRevision != readRevision || len(result.Values) != 1 {
		return 0, nil, recordcodec.CorruptRecord()
	}
	value := result.Values[0]
	if value == nil {
		return 0, nil, conflict()
	}
	if value.Key != key || value.ModRevision <= 0 || value.ModRevision > readRevision {
		return 0, nil, recordcodec.CorruptRecord()
	}
	host, err := remotehosts.DecodeHost(identity.HostID, value.Value)
	if err != nil {
		return 0, nil, err
	}
	if host.Agent == nil || host.Identity(host.Agent.AgentID) != identity {
		return 0, nil, conflict()
	}
	owned, err := hostbindings.Read(ctx, reader, identity.AgentID, readRevision)
	if err != nil {
		return 0, nil, err
	}
	if owned.Binding.HostID != identity.HostID {
		return 0, nil, conflict()
	}
	return value.ModRevision, append(
		owned.Conditions,
		keyvalue.Condition{Key: key, ModRevision: value.ModRevision},
	), nil
}
