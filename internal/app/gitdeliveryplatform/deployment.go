package gitdeliveryplatform

import (
	"fmt"

	"github.com/AlanD20/groundplane/internal/app/publicingressplatform"
	"github.com/AlanD20/groundplane/internal/app/remoteagentplatform"
	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/previewruntime"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type DeploymentOwners struct {
	Store         keyvalue.Store
	Hosts         *remotehost.Service
	Submitter     *acceptedaction.Submitter
	Intents       *idempotency.Coordinator
	Replays       *etcd.IdempotencyRepository
	Ledger        *etcd.ReleaseLedger
	Releases      *releaseoperation.Service
	VolumeRoot    string
	Registry      *config.ManagedGitRegistryConfig
	RemoteTLS     *config.RemoteControllerTLSConfig
	Sessions      *agentchannel.Registry
	PreviewValues previewruntime.Values
	Preview       PreviewOwners
}

// ConfigureDeployment connects native Deploy, registry and Preview authority
// before their listeners or workers are started.
func (runtime *Runtime) ConfigureDeployment(ingress publicingressplatform.Controller, owners DeploymentOwners) (
	remoteagentplatform.ControllerServices, *handlers.RunnerListener, error,
) {
	var empty remoteagentplatform.ControllerServices
	if err := owners.Releases.ConfigurePreviewRuntimeConfiguration(owners.Store, owners.PreviewValues); err != nil {
		return empty, nil, fmt.Errorf("initialize Preview runtime configuration: %w", err)
	}
	remote, err := remoteagentplatform.NewControllerServices(
		owners.Hosts, owners.Store, owners.Submitter, owners.Intents, owners.Replays, owners.Ledger,
		ingress.RemoteDeployServices(owners.Releases, owners.VolumeRoot),
	)
	if err != nil {
		return empty, nil, fmt.Errorf("initialize Remote Host services: %w", err)
	}
	edgeReady := ingress.GitRefreshInput != nil && ingress.GitRestoreStart != nil && remote.OriginInputs != nil
	managed, err := runtime.ConfigureManagedGit(owners.Registry, owners.RemoteTLS, owners.Hosts, remote.Images,
		owners.Sessions, edgeReady)
	if err != nil {
		return empty, nil, fmt.Errorf("initialize managed Git registry: %w", err)
	}
	if err := runtime.configurePreview(owners.Preview, ingress); err != nil {
		return empty, nil, fmt.Errorf("initialize PR previews: %w", err)
	}
	return remote, managed, nil
}
