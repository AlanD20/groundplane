package publicingressplatform

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/controller/publicingressauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type remoteHostCapture struct {
	authority *publicingressauthority.Authority
	source    publicingressauthority.RemoteIngressApprovalSource
	network   publicingressauthority.RemoteIngressNetwork
	approvals config.RemotePublicIngressApprovals
}

type ingressAgentObserver interface {
	publicingressauthority.OriginProxyObserver
	publicingressauthority.RemoteIngressNetwork
}

type hostIngressAuthority struct {
	*publicingressauthority.Authority
	remote *remoteHostCapture
}

func (hosts hostIngressAuthority) Capture(ctx context.Context, hostID string, desired publicingress.Desired) (
	publicingress.Capture, error,
) {
	if _, found := hosts.remote.policy(hostID); found {
		result, err := hosts.CaptureRemoteHost(ctx, hostID, desired, hosts.remote.source, hosts.remote.network)
		return result.Publication, err
	}
	return hosts.Authority.Capture(ctx, hostID, desired)
}

func (hosts hostIngressAuthority) PublicIngressRoutes(ctx context.Context, hostID string) (
	[]api.PublicIngressRouteOption, error,
) {
	_, found := hosts.remote.policy(hostID)
	if !found {
		return hosts.Authority.PublicIngressRoutes(ctx, hostID)
	}
	return hosts.RemoteRouteOptions(ctx, hostID)
}

func (capture *remoteHostCapture) policy(hostID string) (config.RemotePublicIngressPolicy, bool) {
	if capture == nil {
		return config.RemotePublicIngressPolicy{}, false
	}
	return capture.approvals.ForHost(hostID)
}

// CheckStart rechecks current approval and exact process ownership without
// querying an Agent that is already waiting for Start over the same stream.
func (capture *remoteHostCapture) CheckStart(
	ctx context.Context, hostID string, addresses []netip.Addr, seal *ingressexecution.RemoteAuthority, revision int64,
) ([]keyvalue.Condition, error) {
	query, _, err := seal.Open()
	if err != nil {
		return nil, err
	}
	host, err := capture.authority.ReadApprovedRemoteHostAt(ctx, hostID, addresses, revision, capture.source)
	if err != nil {
		return nil, err
	}
	if query.HostId != host.Enrollment.HostID || query.AgentId != host.Enrollment.AgentID ||
		query.EnrollmentGeneration != host.Enrollment.Generation || query.PolicySha256 != host.PolicyDigest ||
		seal.ExecutorGeneration != host.Executor.Generation || seal.ProcessGeneration != host.ProcessGeneration {
		return nil, errs.New(errs.KindStateConflict, "remote ingress review lost its approved Agent process")
	}
	return host.Guards, nil
}

// newRemoteHostCapture binds the configuration to a Controller-ready callback.
// A missing companion disables the remote capture adapter.
func newRemoteHostCapture(
	approvals config.RemotePublicIngressApprovals, authority *publicingressauthority.Authority,
	network publicingressauthority.RemoteIngressNetwork, repository *storage.Repository,
) (*remoteHostCapture, func(context.Context, workexecution.Identity) error, error) {
	if len(approvals.Hosts()) == 0 {
		return nil, nil, nil
	}
	if authority == nil || network == nil {
		return nil, nil, errs.New(errs.KindStateConflict, "remote ingress approval has no exact native admission owner")
	}
	gate, err := newRemoteApprovalGate(approvals, repository)
	if err != nil {
		return nil, nil, err
	}
	source := func(ctx context.Context, hostID string, revision int64) (config.RemotePublicIngressPolicy, []keyvalue.Condition, error) {
		policy, found := approvals.ForHost(hostID)
		if !found {
			return config.RemotePublicIngressPolicy{}, nil, errs.New(
				errs.KindRequestForbidden,
				"remote ingress Host is not approved",
			)
		}
		digest, err := policy.Digest()
		if err != nil {
			return config.RemotePublicIngressPolicy{}, nil, err
		}
		guards, err := gate.conditions(ctx, hostID, digest, revision)
		return policy, guards, err
	}
	return &remoteHostCapture{
		authority: authority, source: source, network: network, approvals: approvals,
	}, gate.ready, nil
}
