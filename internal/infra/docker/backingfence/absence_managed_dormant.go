package backingfence

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ProveMissingManagedDormantPostgres inventories the missing primary under
// the backing lifecycle claim. The only allowed candidate is the exact
// never-started, separately stored instance attested by the caller.
func (executor *Executor) ProveMissingManagedDormantPostgres(ctx context.Context, commands runner.Runner,
	scope backingchange.ManagedPostgresPredecessorAbsence, candidate executionplan.DormantBackingCandidate,
	attest func(context.Context) error,
) (_ AbsenceReceipt, resultErr error) {
	var zero AbsenceReceipt
	prior := scope.Topology
	if ctx == nil || commands == nil || attest == nil || scope.Validate(executor.volumeRoot) != nil ||
		candidate.ContainerID == prior.Primary.ContainerID || candidate.ContainerID == prior.Proxy.ContainerID ||
		candidate.DataVolumeID == prior.Primary.DataVolumeID || (backingchange.PostgresStorageIdentity{
		Device: candidate.DataDevice, Inode: candidate.DataInode}) == prior.PrimaryStorage {
		return zero, invalidDormantCandidateCensus()
	}
	if _, err := candidate.Generation(); err != nil {
		return zero, err
	}
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return executor.censusMissingManagedPostgresPlacement(
		ctx,
		proxy,
		scope,
		candidate.DataVolumeID,
		candidate.ContainerID,
		attest,
	)
}

// VerifyMissingManagedPostgresCleanup repeats the storage and proxy census
// around retirement. After container removal the exact placement volumes may
// still exist, but no container may refer to them.
func (executor *Executor) VerifyMissingManagedPostgresCleanup(
	ctx context.Context,
	proxy *backingproxy.Executor,
	scope backingchange.ManagedPostgresPredecessorAbsence,
	volumeID, containerID string,
	attest func(context.Context) error,
) error {
	if proxy == nil || scope.Validate(executor.volumeRoot) != nil ||
		(containerID == "") != (attest == nil) {
		return invalidDormantCandidateCensus()
	}
	_, err := executor.censusMissingManagedPostgresPlacement(ctx, proxy, scope, volumeID, containerID, attest)
	return err
}

func (executor *Executor) censusMissingManagedPostgresPlacement(
	ctx context.Context,
	proxy *backingproxy.Executor,
	scope backingchange.ManagedPostgresPredecessorAbsence,
	volumeID, containerID string,
	attest func(context.Context) error,
) (AbsenceReceipt, error) {
	prior := scope.Topology
	target := managedPostgresMissingAbsenceTarget(prior)
	volume := AbsenceVolume{ID: volumeID, Key: "db-" + strings.ToLower(volumeID)}
	managed := &managedAbsence{
		selected:          backingproxy.Selection{Proxy: backingproxy.Runtime(prior.Proxy)},
		transition:        backingendpoint.ManagedTransition{Before: prior.Route},
		additionalVolumes: managedPostgresMissingAdditionalVolumes(scope),
		adoptionHolder:    scope.AdoptionHolder,
	}
	if containerID == "" {
		target.RetainedVolumes = append(target.RetainedVolumes, volume)
		managed.checkMissing = func(ctx context.Context) error {
			return proxy.ObserveMissingPostgresTopology(ctx, prior)
		}
	} else {
		managed.dormant = &DormantCandidate{ContainerID: containerID, Volume: volume}
		managed.checkMissing = func(ctx context.Context) error {
			return proxy.ObserveMissingDormantPostgresTopology(ctx, prior, containerID, attest)
		}
	}
	return executor.proveAbsence(ctx, target, managed, nil)
}

func managedPostgresMissingAdditionalVolumes(scope backingchange.ManagedPostgresPredecessorAbsence) []AbsenceVolume {
	var volumes []AbsenceVolume
	for _, volume := range scope.AdditionalVolumes {
		volumes = append(volumes, AbsenceVolume{ID: volume.ID, Key: volume.Key})
	}
	return volumes
}

func managedPostgresMissingAbsenceTarget(prior backingchange.ManagedPostgresTopology) AbsenceTarget {
	return AbsenceTarget{
		ProjectID:        prior.Primary.ProjectID,
		EnvironmentID:    prior.Primary.EnvironmentID,
		ServiceID:        prior.ServiceID,
		PriorContainerID: prior.Primary.ContainerID,
		ConsumerNetwork:  AbsenceNetwork(prior.ConsumerNetwork),
		PrivateNetwork:   AbsenceNetwork(prior.UpstreamNetwork),
		RetainedVolumes:  []AbsenceVolume{{ID: prior.Primary.DataVolumeID, Key: prior.Primary.DataVolumeKey}},
	}
}
