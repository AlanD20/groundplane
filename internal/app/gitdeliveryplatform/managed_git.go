package gitdeliveryplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/app/remoteagentplatform"
	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/controller/remotegitregistry"
	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/internal/controller/remoteimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/registryimages"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (runtime *Runtime) ConfigureManagedGit(
	cfg *config.ManagedGitRegistryConfig, remote *config.RemoteControllerTLSConfig, hosts *remotehost.Service,
	fetch *remoteimage.Service, sessions *agentchannel.Registry, deployEdgeReady bool,
) (*handlers.RunnerListener, error) {
	// Retained Fetch receipts remain readable when managed admission is disabled.
	if fetch != nil {
		if err := runtime.bridge.ConfigureManagedGitFetch(fetch); err != nil {
			return nil, err
		}
	}
	if cfg == nil {
		return nil, nil
	}
	if runtime.bridge == nil || runtime.Operator == nil || fetch == nil || hosts == nil || sessions == nil {
		return nil, errs.New(errs.KindInternal, "managed Git registry requires enrolled Host and deployment services")
	}
	probes := remotegitregistry.NewProbes()
	listener, err := remoteagentplatform.ManagedGitListener(cfg, remote, hosts, fetch, probes)
	if err != nil {
		return nil, err
	}
	if err := fetch.ConfigureManagedGit(remoteimage.ManagedGitDependencies{
		ResolveImage: registryimages.Local{}.ResolveManagedGitImage,
		Ready: func(hostID, agentID string, processGeneration [16]byte, hostRevision int64) bool {
			enrollment, ready := sessions.ManagedGitImageEnrollment(hostID, agentID, processGeneration)
			return ready && enrollment.HostRevision == hostRevision && probes.Recent(enrollment)
		},
		Placement: runtime.bridge.ManagedGitFetchPlacement,
		Authorize: runtime.authorizeManagedGitFetch,
	}); err != nil {
		return nil, err
	}
	if listener != nil && deployEdgeReady {
		if err := runtime.bridge.EnableManagedGitDeploy(); err != nil {
			return nil, err
		}
	}
	return listener, nil
}

func (runtime *Runtime) authorizeManagedGitFetch(
	ctx context.Context, input remoteimage.GitFetchInput, revision int64,
) ([]keyvalue.Condition, error) {
	return runtime.Operator.AuthorizeManagedFetch(ctx, gitdelivery.ManagedFetchAuthority{
		Target: gitdelivery.Target{
			TenantID: input.Scope.TenantID, ProjectID: input.Scope.ProjectID,
			EnvironmentID: input.Scope.EnvironmentID, ServiceID: input.ServiceID,
		},
		Placement: gitdelivery.Placement{
			HostID: input.HostID, ServingReleaseID: input.ServingReleaseID, Remote: true,
		},
		TaskID: input.TaskID, RequestID: input.RequestID, Image: input.Image,
	}, revision)
}
