package remotegitregistry

import (
	"context"
	"crypto/tls"

	"github.com/AlanD20/groundplane/internal/common/ids"
	enrollment "github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// StartedGitFetch returns the immutable plan and ID of its exact attempt while it is
// current, durably Started, and still authorized by the Git run and enrollment.
// It must validate the supplied enrollment revision in its fixed read view.
type StartedGitFetch func(ctx context.Context, peer enrollment.Authorization, serviceID, requestID string) (
	remoteimages.Plan, string, error,
)

type Authority struct {
	hosts   *remotehost.Service
	started StartedGitFetch
	probes  *Probes
}

func NewAuthority(
	hosts *remotehost.Service,
	started StartedGitFetch,
	probes ...*Probes,
) (*Authority, error) {
	if hosts == nil || started == nil || len(probes) > 1 {
		return nil, errs.New(
			errs.KindInternal,
			"private Git registry requires enrollment and started Fetch authority",
		)
	}
	authority := &Authority{hosts: hosts, started: started}
	if len(probes) == 1 {
		authority.probes = probes[0]
	}
	return authority, nil
}

// Authorize checks the presented certificate against the current enrollment on
// every request. The Docker registry probe conveys no image access.
func (authority *Authority) Authorize(
	ctx context.Context,
	tlsPeer tls.ConnectionState,
	resource Resource,
) (Grant, error) {
	peer, err := authority.hosts.Authorize(ctx, tlsPeer)
	if err != nil {
		return Grant{}, err
	}
	if resource == (Resource{Kind: Probe}) {
		authority.probes.record(peer)
		return Grant{}, nil
	}
	if (resource.Kind != Manifest && resource.Kind != Blob) ||
		ids.Validate(ids.KindService, resource.ServiceID) != nil ||
		ids.Validate(ids.KindOperation, resource.RequestID) != nil ||
		!workloadimage.LocalIDValid(resource.Digest) {
		return Grant{}, deniedGrant()
	}
	plan, attemptID, err := authority.started(ctx, peer, resource.ServiceID, resource.RequestID)
	if err != nil {
		return Grant{}, err
	}
	return grantFromPlan(peer.Identity, resource, plan, attemptID)
}

func grantFromPlan(
	peer enrollment.Identity,
	resource Resource,
	plan remoteimages.Plan,
	attemptID string,
) (Grant, error) {
	git := plan.Git
	matchedPeer := plan.Executor.HostID == peer.HostID && plan.Executor.AgentID == peer.AgentID
	if ids.Validate(ids.KindAttempt, attemptID) != nil || git == nil || plan.Validate() != nil || !matchedPeer ||
		git.ServiceID != resource.ServiceID ||
		git.RequestID != resource.RequestID {
		return Grant{}, deniedGrant()
	}
	switch resource.Kind {
	case Manifest:
		if resource.Digest == plan.Image.ManifestDigest {
			return Grant{AttemptID: attemptID, Digest: resource.Digest, Size: git.ManifestSize}, nil
		}
	case Blob:
		for _, blob := range git.Blobs {
			if blob.Digest == resource.Digest {
				return Grant{AttemptID: attemptID, Digest: blob.Digest, Size: blob.Size}, nil
			}
		}
	}
	return Grant{}, deniedGrant()
}

func deniedGrant() error {
	return errs.New(errs.KindRequestForbidden, "private Git registry object is not authorized")
}
