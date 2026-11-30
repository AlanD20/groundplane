package gitreleasebridge

import (
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// EnableManagedGitDeploy is called at startup after composition has wired the
// private registry, native remote Deploy, ingress refresh and recovery owners.
// Configuring the Fetch owner alone leaves new remote Git deployments closed.
func (service *Service) EnableManagedGitDeploy() error {
	if service == nil || service.managedGit == nil || service.releases == nil || service.queue == nil ||
		service.ledger == nil || service.store == nil || service.managedGitDeploy {
		return errs.New(errs.KindInternal, "managed Git deployment bridge configuration is incomplete")
	}
	service.managedGitDeploy = true
	return nil
}

// ManagedGitDeployEnabled exposes this composition's startup admission gate.
func (service *Service) ManagedGitDeployEnabled() bool {
	return service != nil && service.managedGitDeploy
}

func (service *Service) placementPolicy(placed Placement) (gitdelivery.RolloutPolicy, error) {
	if placed.Remote && !service.managedGitDeploy {
		return gitdelivery.RolloutPolicy{}, managedGitDeployUnavailable()
	}
	strategy, err := release.DeploymentStrategy("", string(placed.Desired.Strategy))
	if err != nil {
		return gitdelivery.RolloutPolicy{}, err
	}
	policy := gitdelivery.RolloutPolicy{
		Strategy: strategy, OnFailure: release.OnFailure(placed.Desired.OnFailure.WithDefault()),
	}
	if placed.Remote && !policy.SupportsManagedGitDeploy() {
		return gitdelivery.RolloutPolicy{}, errs.New(errs.KindStateConflict,
			"Git deployment on a remote Host requires Recreate with switch-back on failure")
	}
	if placed.Remote &&
		(!placed.servingSingletonRecreate || placed.Desired.Replicas < 0 || placed.Desired.Replicas > 1) {
		return gitdelivery.RolloutPolicy{}, errs.New(errs.KindStateConflict,
			"Git deployment on a remote Host requires one replica and a serving Recreate Deployment")
	}
	return policy, nil
}

func managedGitDeployUnavailable() error {
	return errs.New(
		errs.KindStateConflict,
		"Git deployment to a remote Host requires configured traffic cutover and recovery",
	)
}
