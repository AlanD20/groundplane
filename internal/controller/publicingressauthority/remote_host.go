package publicingressauthority

import (
	"context"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
)

// RemoteIngressApprovalSource resolves a protected, approved policy for the
// enclosing Host read revision. Each returned exact key guards the approval
// through native admission. A process-local configuration lookup alone does not
// implement this contract.
type RemoteIngressApprovalSource func(context.Context, string, int64) (config.RemotePublicIngressPolicy, []keyvalue.Condition, error)

type RemoteIngressNetwork interface {
	VerifyRemotePublicIngress(context.Context, remotehost.Identity, [16]byte, string, netip.AddrPort, NetworkRequest) (
		map[string]ingressexecution.NetworkEndpoint, error,
	)
}

// ApprovedRemoteHost is the fixed durable authority used for Host review.
// Enrollment generation is independent of executor generation.
type ApprovedRemoteHost struct {
	Enrollment        remotehost.Identity
	Executor          workexecution.Identity
	ProcessGeneration [16]byte
	PolicyDigest      string
	Relay             netip.AddrPort
	ReadRevision      int64
	Guards            []keyvalue.Condition
}

type RemoteHostCapture struct {
	Publication publicingress.Capture
	Host        ApprovedRemoteHost
}

// CaptureRemoteHost is a separate authority entry point. Callers must install
// an admission/Start owner that retains and seals the returned Host identity
// before exposing remote execution through the public ingress Service.
func (authority *Authority) CaptureRemoteHost(
	ctx context.Context, hostID string, desired publicingress.Desired, approvals RemoteIngressApprovalSource,
	network RemoteIngressNetwork,
) (RemoteHostCapture, error) {
	if authority == nil || authority.releases == nil || network == nil {
		return RemoteHostCapture{}, conflict("remote public ingress requires exact Host and serving evidence")
	}
	if err := validatePublicationRouteCount(desired); err != nil {
		return RemoteHostCapture{}, err
	}
	host, err := authority.ReadApprovedRemoteHostAt(ctx, hostID, desired.Addresses, 0, approvals)
	if err != nil {
		return RemoteHostCapture{}, err
	}
	var remote *ingressexecution.RemoteAuthority
	capture, err := authority.captureForHost(ctx, desired, captureHost{
		executor: host.Executor, readRevision: host.ReadRevision, guards: host.Guards,
		router: authority.routerProjector,
		verify: func(ctx context.Context, request NetworkRequest) (map[string]ingressexecution.NetworkEndpoint, error) {
			query, err := serviceobservation.PublicIngressRequest(host.Enrollment, host.PolicyDigest, request)
			if err != nil {
				return nil, err
			}
			endpoints, err := network.VerifyRemotePublicIngress(ctx, host.Enrollment, host.ProcessGeneration,
				host.PolicyDigest, host.Relay, request)
			if err != nil {
				return nil, err
			}
			expected, err := serviceobservation.PublicIngressResult(query, endpoints)
			if err != nil {
				return nil, err
			}
			remote, err = ingressexecution.NewRemoteAuthority(
				host.Executor.Generation,
				host.ProcessGeneration,
				query,
				expected,
			)
			if err != nil {
				return nil, err
			}
			return endpoints, nil
		},
	})
	if err != nil {
		return RemoteHostCapture{}, err
	}
	capture.Remote = remote
	capture.RemoteHostGuards = host.Guards
	return RemoteHostCapture{Publication: capture, Host: host}, nil
}

// ReadApprovedRemoteHostAt binds policy approval to the active enrolled Host,
// exact capable executor and process. It performs no Agent stream operations,
// so a future Start authority can join these conditions inside its effect CAS.
func (authority *Authority) ReadApprovedRemoteHostAt(
	ctx context.Context, hostID string, addresses []netip.Addr, revision int64, approvals RemoteIngressApprovalSource,
) (ApprovedRemoteHost, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return ApprovedRemoteHost{}, err
	}
	if authority == nil || authority.store == nil || approvals == nil || revision < 0 ||
		ids.Validate(ids.KindHost, hostID) != nil {
		return ApprovedRemoteHost{}, conflict("remote public ingress requires an enrolled and approved Host")
	}
	enrollment, hostGuard, revision, err := authority.readRemoteIngressEnrollment(ctx, hostID, revision)
	if err != nil {
		return ApprovedRemoteHost{}, err
	}
	policy, approvalGuards, err := approvals(ctx, hostID, revision)
	if err != nil {
		return ApprovedRemoteHost{}, err
	}
	digest, err := policy.Digest()
	if err != nil {
		return ApprovedRemoteHost{}, err
	}
	if !policy.AllowsBind(hostID, addresses) || !validRemoteIngressApprovalGuards(approvalGuards, revision) {
		return ApprovedRemoteHost{}, conflict("listener addresses do not match the approved remote Host policy")
	}
	resolver, err := hostplacement.New(authority.store)
	if err != nil {
		return ApprovedRemoteHost{}, err
	}
	selected, err := resolver.ResolveRemote(ctx, hostID, revision, workexecution.PublicIngress)
	if err != nil {
		return ApprovedRemoteHost{}, err
	}
	if selected.Identity.AgentID != enrollment.AgentID || selected.ProcessGeneration == [16]byte{} ||
		!slices.Contains(selected.Conditions, hostGuard) {
		return ApprovedRemoteHost{}, conflict("remote ingress executor does not match the active Host enrollment")
	}
	return ApprovedRemoteHost{
		Enrollment: enrollment, Executor: selected.Identity, ProcessGeneration: selected.ProcessGeneration,
		PolicyDigest: digest, Relay: policy.RelayAddress(), ReadRevision: revision,
		Guards: append(slices.Clone(selected.Conditions), approvalGuards...),
	}, nil
}

func validRemoteIngressApprovalGuards(guards []keyvalue.Condition, revision int64) bool {
	if len(guards) == 0 {
		return false
	}
	for _, guard := range guards {
		if guard.Key == "" || guard.Prefix || guard.ModRevision <= 0 || guard.ModRevision > revision {
			return false
		}
	}
	return true
}

func (authority *Authority) readRemoteIngressEnrollment(
	ctx context.Context, hostID string, revision int64,
) (remotehost.Identity, keyvalue.Condition, int64, error) {
	key := remotehosts.Key(hostID)
	read, err := authority.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return remotehost.Identity{}, keyvalue.Condition{}, 0, err
	}
	if read == nil {
		return remotehost.Identity{}, keyvalue.Condition{}, 0, incomplete(
			"remote ingress enrollment read is unavailable",
		)
	}
	defer keyvalue.ClearValues(read.Values)
	if read.ReadRevision <= 0 || (revision > 0 && read.ReadRevision != revision) || len(read.Values) != 1 {
		return remotehost.Identity{}, keyvalue.Condition{}, 0, incomplete(
			"remote ingress enrollment view is incomplete",
		)
	}
	value := read.Values[0]
	if value == nil {
		return remotehost.Identity{}, keyvalue.Condition{}, 0, conflict(
			"remote ingress requires an active enrolled Host",
		)
	}
	if value.Key != key || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision {
		return remotehost.Identity{}, keyvalue.Condition{}, 0, incomplete(
			"remote ingress enrollment revision is invalid",
		)
	}
	host, err := remotehosts.DecodeHost(hostID, value.Value)
	if err != nil {
		return remotehost.Identity{}, keyvalue.Condition{}, 0, err
	}
	if host.Agent == nil {
		return remotehost.Identity{}, keyvalue.Condition{}, 0, conflict(
			"remote ingress requires an active enrolled Agent",
		)
	}
	return host.Identity(host.Agent.AgentID), keyvalue.Condition{Key: key, ModRevision: value.ModRevision},
		read.ReadRevision, nil
}
