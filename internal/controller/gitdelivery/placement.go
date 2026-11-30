package gitdelivery

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Placement binds a Git run to the exact Host and serving Release at admission.
// An absent placement identifies a preexisting local run only.
type Placement struct {
	HostID           string `json:"host_id"`
	ServingReleaseID string `json:"serving_release_id,omitempty"`
	Remote           bool   `json:"remote,omitempty"`
}

const placementKind = "git-deployment-placement"

type placementRecord struct {
	RunID     string    `json:"run_id"`
	Target    Target    `json:"target"`
	Placement Placement `json:"placement"`
}

func placementKey(id string) string { return root + "placements/" + id }

func decodePlacedRun(entry, companion *keyvalue.KeyValue, id string, at int64) (Run, error) {
	run, err := decodeRun(entry, id)
	if err != nil {
		return Run{}, err
	}
	return attachRunPlacement(run, entry.ModRevision, companion, at)
}

func attachRunPlacement(run Run, runRevision int64, companion *keyvalue.KeyValue, at int64) (Run, error) {
	if companion == nil {
		return run, nil
	}
	placement, err := recordcodec.Decode[placementRecord](companion.Value, placementKind)
	if err != nil || companion.Key != placementKey(run.ID) || companion.ModRevision <= 0 ||
		companion.ModRevision > runRevision || runRevision > at || placement.RunID != run.ID ||
		placement.Target != run.Binding.Target || !placement.Placement.valid() {
		return Run{}, errs.New(errs.KindInternal, "invalid stored Git deployment placement")
	}
	run.Placement = placement.Placement
	return run, nil
}

func (repository *Repository) readPlacedRun(ctx context.Context, id string, at int64) (Run, error) {
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{
		Keys: []string{runKey(id), placementKey(id)}, Revision: at,
	})
	if err != nil {
		return Run{}, err
	}
	if read == nil || len(read.Values) != 2 || read.ReadRevision <= 0 || at > 0 && read.ReadRevision != at {
		return Run{}, errs.New(errs.KindInternal, "Git deployment placement read is incomplete")
	}
	return decodePlacedRun(read.Values[0], read.Values[1], id, read.ReadRevision)
}

func (placement Placement) valid() bool {
	return ids.Validate(ids.KindHost, placement.HostID) == nil &&
		(placement.ServingReleaseID == "" && !placement.Remote ||
			ids.Validate(ids.KindDeployment, placement.ServingReleaseID) == nil)
}

func (service *Service) placementAuthority(ctx context.Context, run Run) ([]keyvalue.Condition, error) {
	policy, current, guards, err := service.releases.Policy(ctx, run.Binding.Target)
	if err != nil {
		return nil, err
	}
	if err := service.validatePlacementCapture(policy, current, guards); err != nil {
		return nil, err
	}
	if run.Placement != (Placement{}) && current != run.Placement {
		return nil, errs.New(errs.KindStateConflict, "Git deployment target changed serving Host or Release")
	}
	if current.Remote && (!run.Placement.Remote || policy != run.Policy) {
		return nil, errs.New(errs.KindStateConflict, "Git deployment target changed its captured remote rollout policy")
	}
	return guards, nil
}

type managedGitDeployReadiness interface {
	ManagedGitDeployEnabled() bool
}

func (service *Service) validatePlacementCapture(
	policy RolloutPolicy,
	placement Placement,
	guards []keyvalue.Condition,
) error {
	if !placement.valid() || len(guards) == 0 {
		return errs.New(errs.KindInternal, "Git deployment lacks captured Host authority")
	}
	if placement.Remote {
		ready, ok := service.releases.(managedGitDeployReadiness)
		if !ok || !ready.ManagedGitDeployEnabled() || !policy.SupportsManagedGitDeploy() {
			return errs.New(
				errs.KindStateConflict,
				"Git deployment to a remote Host requires verified traffic cutover and recovery",
			)
		}
	}
	return nil
}

// SupportsManagedGitDeploy describes the bounded same-Host rollout whose
// native Work can restore the serving predecessor if deployment fails.
func (policy RolloutPolicy) SupportsManagedGitDeploy() bool {
	return policy.Strategy == release.StrategyRecreate && policy.OnFailure == release.OnFailureSwitchBack
}
