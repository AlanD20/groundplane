package publicingressplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent"
	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	runtime "github.com/AlanD20/groundplane/internal/infra/publicingress"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func configureRemoteAgent(
	configPath string,
	cfg *config.PublicIngressConfig,
	enrolled remotehost.Identity,
	client *agent.Client,
	local *runtime.Local,
	journal *agentworkjournal.Journal,
) error {
	if cfg.AllowedBindAddresses == nil {
		return nil
	}
	policy, err := cfg.RemotePublicIngressApproval()
	if err != nil {
		return err
	}
	if !enrolled.Valid() || policy.HostID != enrolled.HostID {
		return errs.New(errs.KindStateConflict, "remote ingress approval does not match the enrolled Host")
	}
	digest, err := policy.Digest()
	if err != nil {
		return err
	}
	err = client.SetRemotePublicIngressObserver(
		enrolled,
		digest,
		func(ctx context.Context, request ingressexecution.NetworkRequest) (
			map[string]ingressexecution.NetworkEndpoint, error,
		) {
			if !policy.AllowsBind(request.HostID, request.Addresses) {
				return nil, errs.New(
					errs.KindRequestForbidden,
					"requested listener addresses are outside the installed Host approval",
				)
			}
			if err := verifyInstalledRemoteIngress(ctx, configPath, digest, cfg.Relay.Key); err != nil {
				return nil, err
			}
			return local.Verify(ctx, request)
		},
	)
	if err != nil {
		return err
	}
	return client.ConfigureRemotePublicIngressExecutor(journal, local)
}

func verifyInstalledRemoteIngress(ctx context.Context, path, digest, relayKey string) error {
	current, err := config.LoadPublicIngress(ctx, path)
	if err != nil {
		return err
	}
	if current == nil || current.Relay.Key != relayKey {
		return errs.New(errs.KindStateConflict, "installed remote public ingress configuration changed")
	}
	policy, err := current.RemotePublicIngressApproval()
	if err != nil {
		return err
	}
	currentDigest, err := policy.Digest()
	if err != nil {
		return err
	}
	if currentDigest != digest {
		return errs.New(errs.KindStateConflict, "installed remote public ingress approval changed")
	}
	return nil
}
