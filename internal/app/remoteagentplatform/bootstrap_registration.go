package remoteagentplatform

import (
	"context"
	"encoding/pem"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/controller/agentbootstrap"
	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteregistrations"
	"github.com/AlanD20/groundplane/internal/infra/remotetls"
)

func ConfigureRegistration(
	ctx context.Context,
	cfg config.ControllerConfig,
	bootstrap *config.RemoteAgentBootstrapConfig,
	hosts *remotehost.Service,
	store remotehosts.Store,
	key *ageinfra.ControllerKey,
	setup SetupOperator,
) (*remotehost.RegistrationService, *agentbootstrap.Server, error) {
	if bootstrap == nil {
		return nil, nil, nil
	}
	registration, err := remotehost.NewRegistrationService(hosts, remoteregistrations.NewRepository(store),
		remotehosts.NewRepository(store), secretvalue.NewControllerKeyCipher(key), setup.requireReady)
	if err != nil {
		return nil, nil, err
	}
	authority, err := remotetls.Authority(cfg.RemoteAgent.EnrollmentCACertificate)
	if err != nil {
		return nil, nil, err
	}
	enrollmentCA := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: authority.Raw}))
	server, err := agentbootstrap.New(
		ctx,
		*bootstrap,
		func(ctx context.Context, hostID, secret, csr string) (agentbootstrap.Response, error) {
			result, err := registration.Redeem(ctx, hostID, secret, csr)
			if err != nil {
				return agentbootstrap.Response{}, err
			}
			return agentbootstrap.Response{
				HostID: result.Identity.HostID, AgentID: result.Identity.AgentID, Generation: result.Identity.Generation,
				Certificate: result.Certificate, EnrollmentCACertificate: enrollmentCA, VolumeRoot: cfg.Storage.VolumeRoot,
			}, nil
		},
	)
	if err != nil {
		return nil, nil, err
	}
	return registration, server, nil
}
