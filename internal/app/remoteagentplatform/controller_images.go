package remoteagentplatform

import (
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/privateorigin"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/internal/controller/remoteimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/registryimages"
)

type ControllerServices struct {
	Hosts        *remotehost.Operator
	Fetch        handlers.RemoteImageFetcher
	Images       *remoteimage.Service
	Origins      *privateorigin.Work
	OriginInputs *privateorigin.DeployInputs
}

type DeployServices struct {
	Releases    *releaseoperation.Service
	Source      privateorigin.Source
	Readiness   releaseoperation.RemoteOriginReadiness
	MoveIngress *publicingress.Service
	GitRefresh  releaseoperation.GitRefreshCapture
	VolumeRoot  string
}

func (services ControllerServices) HostOperator(registration *remotehost.RegistrationService,
	origin, pin string, sessions *agentchannel.Registry,
) handlers.RemoteHostOperator {
	if services.Hosts == nil {
		return nil
	}
	services.Hosts.ConfigureRegistration(registration, origin, pin, func(host remotehost.HostView) bool {
		current, ok := sessions.Snapshot(host.AgentID)
		return ok && current.Online && !current.Revoked && current.Generation == host.Generation &&
			!current.LastReady.IsZero()
	})
	return services.Hosts
}

func NewControllerServices(service *remotehost.Service, store keyvalue.Store, submitter *acceptedaction.Submitter,
	intents *idempotency.Coordinator, replays *etcd.IdempotencyRepository,
	ledger *etcd.ReleaseLedger, deploy DeployServices,
) (ControllerServices, error) {
	if service == nil {
		return ControllerServices{}, nil
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		return ControllerServices{}, err
	}
	hosts, err := remotehost.NewOperator(service, remotehosts.NewRepository(store), intents, replays)
	if err != nil {
		return ControllerServices{}, err
	}
	images, err := remoteimage.New(store, queue, submitter, registryimages.Local{}, intents, replays)
	if err != nil {
		return ControllerServices{}, err
	}
	origins, err := privateorigin.New(store, queue)
	if err != nil {
		return ControllerServices{}, err
	}
	var inputs *privateorigin.DeployInputs
	if deploy.Source != nil {
		inputs, err = origins.DeployInputs(ledger, deploy.Source)
		if err != nil {
			return ControllerServices{}, err
		}
		err = deploy.Releases.ConfigureRemoteDeployment(store, deploy.Readiness, deploy.VolumeRoot)
		if err != nil {
			return ControllerServices{}, err
		}
		if deploy.MoveIngress != nil {
			if err := deploy.Releases.ConfigureMoveIngress(deploy.MoveIngress); err != nil {
				return ControllerServices{}, err
			}
		}
		if deploy.GitRefresh != nil {
			if err := deploy.Releases.ConfigureGitRefresh(deploy.GitRefresh); err != nil {
				return ControllerServices{}, err
			}
		}
	}
	return ControllerServices{Hosts: hosts, Fetch: images, Images: images, Origins: origins, OriginInputs: inputs}, nil
}
