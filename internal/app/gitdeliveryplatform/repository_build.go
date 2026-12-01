package gitdeliveryplatform

import (
	"net"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/controller/repositorybuild"
	"github.com/AlanD20/groundplane/internal/infra/etcd/executiondiagnostics"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/repositorybuilder"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (runtime *Runtime) configureRepositoryBuild(dependencies RuntimeDependencies) error {
	configuration := dependencies.Config.RepositoryBuild
	if configuration == nil {
		return nil
	}
	resolver, err := netip.ParseAddr(configuration.Resolver)
	if err != nil {
		return errs.New(errs.KindValidationFailed, "invalid repository Build DNS resolver")
	}
	denied, err := buildDeniedNetworks(configuration.Denied)
	if err != nil {
		return err
	}
	builder, err := repositorybuilder.New(repositorybuilder.Config{
		User: configuration.User, StateRoot: configuration.StateRoot,
		Buildctl: configuration.Buildctl, Buildkitd: configuration.Buildkitd, BPFTool: configuration.BPFTool,
		Resolver: resolver, Denied: denied, CPUPercent: configuration.CPUPercent,
		MemoryBytes: configuration.MemoryBytes, StorageBytes: configuration.StorageBytes,
		OutputBytes: configuration.OutputBytes, Timeout: 25 * time.Minute,
	}, runner.New(dependencies.Logger))
	if err != nil {
		return err
	}
	queue, err := workqueue.NewRepository(dependencies.Store)
	if err != nil {
		return err
	}
	diagnostics, err := executiondiagnostics.New(dependencies.Store, queue)
	if err != nil {
		return err
	}
	executor, err := repositorybuild.NewNativeExecutor(
		configuration.StagingRoot,
		dependencies.Store,
		runtime.Operator,
		builder,
		diagnostics,
	)
	if err != nil {
		return err
	}
	work, err := repositorybuild.New(dependencies.Accepted, dependencies.Intents, dependencies.Replays,
		runtime.Operator, dependencies.Store, executor)
	if err != nil {
		return err
	}
	runtime.Operator.ConfigureManagedBuilds(work)
	runtime.RepositoryBuild = work
	return nil
}

func buildDeniedNetworks(configured []string) ([]netip.Prefix, error) {
	denied := make([]netip.Prefix, 0, len(configured))
	for _, value := range configured {
		network, err := netip.ParsePrefix(value)
		if err != nil {
			return nil, errs.New(errs.KindValidationFailed, "invalid repository Build denied network")
		}
		denied = append(denied, network.Masked())
	}
	addresses, err := net.InterfaceAddrs()
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	for _, address := range addresses {
		if network, ok := address.(*net.IPNet); ok && network.IP.To4() != nil {
			prefix, err := netip.ParsePrefix(network.String())
			if err != nil {
				return nil, errs.Wrap(errs.KindInternal, err)
			}
			denied = append(denied, prefix.Masked())
		}
	}
	return denied, nil
}
