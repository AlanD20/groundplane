package remoteagentplatform

import (
	"github.com/AlanD20/groundplane/internal/agent"
	"github.com/AlanD20/groundplane/internal/agent/remotefetchruntime"
	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/infra/registryimages"
)

func configureImageFetch(
	cfg config.AgentConfig,
	client *agent.Client,
	journal remotefetchruntime.Journal,
) error {
	var managed remotefetchruntime.ManagedGitHost
	if cfg.ManagedGit != nil {
		managed = registryimages.Local{}
	}
	executor, err := remotefetchruntime.New(journal, registryimages.Local{}, managed)
	if err != nil {
		return err
	}
	if err := client.ConfigureRemoteImage(executor); err != nil || cfg.ManagedGit == nil {
		return err
	}
	return configureManagedGitProof(cfg, client)
}
