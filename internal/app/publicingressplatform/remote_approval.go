package publicingressplatform

import (
	"context"
	"sync/atomic"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type remoteApprovalGate struct {
	repository *storage.Repository
	hosts      []storage.RemoteHostApproval
	writer     atomic.Pointer[workexecution.Identity]
}

func newRemoteApprovalGate(approvals config.RemotePublicIngressApprovals, repository *storage.Repository) (
	*remoteApprovalGate, error,
) {
	ids := approvals.Hosts()
	if len(ids) == 0 {
		return nil, nil
	}
	if repository == nil {
		return nil, errs.New(errs.KindInternal, "remote ingress approvals have no storage owner")
	}
	hosts := make([]storage.RemoteHostApproval, 0, len(ids))
	for _, hostID := range ids {
		policy, found := approvals.ForHost(hostID)
		if !found {
			return nil, errs.New(errs.KindInternal, "remote ingress approval inventory changed")
		}
		digest, err := policy.Digest()
		if err != nil {
			return nil, err
		}
		hosts = append(hosts, storage.RemoteHostApproval{HostID: hostID, PolicyDigest: digest})
	}
	return &remoteApprovalGate{repository: repository, hosts: hosts}, nil
}

func (gate *remoteApprovalGate) ready(ctx context.Context, writer workexecution.Identity) error {
	if previous := gate.writer.Load(); previous != nil && *previous != writer {
		return errs.New(errs.KindStateConflict, "remote ingress Controller approval was already registered")
	}
	if err := gate.repository.PublishRemoteApprovals(ctx, writer, gate.hosts); err != nil {
		return err
	}
	if !gate.writer.CompareAndSwap(nil, &writer) && *gate.writer.Load() != writer {
		return errs.New(errs.KindStateConflict, "remote ingress Controller approval was already registered")
	}
	return nil
}

func (gate *remoteApprovalGate) conditions(ctx context.Context, hostID, digest string, revision int64) (
	[]keyvalue.Condition, error,
) {
	writer := gate.writer.Load()
	if writer == nil {
		return nil, errs.New(errs.KindStateConflict, "remote ingress Controller approval is awaiting startup")
	}
	return gate.repository.RemoteApprovalConditions(ctx, *writer, hostID, digest, revision)
}
