package agentregistration

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RegisterPrivateOriginPeer binds the public origin identity to the current
// authenticated enrollment and the exact registered Agent process.
func (repository *Repository) RegisterPrivateOriginPeer(ctx context.Context, remote remotehost.Authorization,
	process [16]byte, peer storage.Peer,
) error {
	authorization, err := repository.ResolveRemoteWorkIdentity(ctx, remote, process)
	if err != nil {
		return err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return err
	}
	state, err := storage.ReadState(ctx, repository.store, remote.Identity.HostID, 0)
	if err != nil {
		return err
	}
	change, err := storage.PreparePeer(ctx, repository.store, remote, peer, state.ReadRevision)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	if len(change.Mutations) == 0 {
		// Ready can report the exact same tuple repeatedly. Preserve the peer
		// revision and verify the process in the same view as that tuple.
		return repository.checkPeerProcess(ctx, guards, state.ReadRevision)
	}
	joined, err := workqueue.JoinChanges(change, workqueue.Change{Conditions: guards})
	if err != nil {
		return err
	}
	result, err := repository.store.Transact(ctx, joined.Conditions, joined.Mutations)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return originPeerAuthorityChanged()
	}
	return nil
}

func (repository *Repository) checkPeerProcess(ctx context.Context, guards []keyvalue.Condition, revision int64) error {
	keys := make([]string, len(guards))
	for i, guard := range guards {
		keys[i] = guard.Key
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return err
	}
	if read == nil {
		return originPeerAuthorityChanged()
	}
	defer keyvalue.ClearValues(read.Values)
	if read.ReadRevision != revision || len(read.Values) != len(keys) {
		return originPeerAuthorityChanged()
	}
	for i, value := range read.Values {
		if value == nil || value.Key != keys[i] || value.ModRevision != guards[i].ModRevision {
			return originPeerAuthorityChanged()
		}
	}
	return nil
}

func originPeerAuthorityChanged() error {
	return errs.New(errs.KindStateConflict, "private origin peer enrollment or Agent process changed")
}
