package backingfence

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/client"
)

// ObserveDirectRestoreAbsence opens the fixed local Docker endpoint for a
// read-only review census. Execution must independently repeat the census
// under the Backing lifecycle claim before enabling any candidate.
func ObserveDirectRestoreAbsence(
	ctx context.Context,
	volumeRoot string,
	target AbsenceTarget,
) (_ AbsenceReceipt, resultErr error) {
	executor, err := New(volumeRoot)
	if err != nil {
		return AbsenceReceipt{}, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return executor.proveDirectReviewAbsence(ctx, target)
}

func (executor *Executor) proveDirectReviewAbsence(ctx context.Context, target AbsenceTarget) (AbsenceReceipt, error) {
	if ctx == nil || target.Candidate != nil || target.PrivateNetwork != (AbsenceNetwork{}) ||
		target.ConsumerNetwork.DockerID != "" || len(target.RetainedVolumes) != 1 {
		return AbsenceReceipt{}, errs.New(
			errs.KindValidationFailed,
			"Direct restore review requires exactly one owned consumer network and retained volume",
		)
	}
	if _, err := validateAbsenceTarget(executor.volumeRoot, target); err != nil {
		return AbsenceReceipt{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, absenceLimit)
	defer cancel()
	name, err := networkname.New(target.ConsumerNetwork.ID)
	if err != nil {
		return AbsenceReceipt{}, err
	}
	seen, err := executor.docker.NetworkInspect(ctx, name, client.NetworkInspectOptions{})
	if err != nil || !lowerHexID(seen.Network.ID) || seen.Network.Name != name ||
		!scopeResource(seen.Network.Labels, target, "network") {
		return AbsenceReceipt{}, censusConflict("Direct restore review could not pin the owned consumer network", err)
	}
	target.ConsumerNetwork.DockerID = seen.Network.ID
	proof, err := executor.ProveAbsence(ctx, target)
	if err != nil {
		return AbsenceReceipt{}, err
	}
	if proof.ConsumerDockerID != target.ConsumerNetwork.DockerID {
		return AbsenceReceipt{}, censusConflict("Direct restore consumer network changed during the census", nil)
	}
	return proof, nil
}
