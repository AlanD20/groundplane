package backingfence

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ObserveManagedRestorePredecessor distinguishes the exact installed container
// from a positively censused absence. Inspect failures grant neither outcome.
func ObserveManagedRestorePredecessor(ctx context.Context, volumeRoot string, commands runner.Runner,
	scope backingchange.ManagedPostgresPredecessorAbsence,
) (_ bool, _ *backingchange.ManagedPostgresAbsenceObservation, resultErr error) {
	if ctx == nil || commands == nil || scope.Validate(volumeRoot) != nil {
		return false, nil, errs.New(
			errs.KindValidationFailed,
			"Managed PostgreSQL predecessor review requires its exact installed topology",
		)
	}
	census, err := New(volumeRoot)
	if err != nil {
		return false, nil, err
	}
	defer func() {
		if err := census.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	current, err := census.Inspect(ctx, scope.Topology.Primary)
	if err != nil {
		return false, nil, err
	}
	if current.Status == Running || current.Status == Exited {
		return true, nil, nil
	}
	if current.Status != Absent {
		return false, nil, errs.New(errs.KindStateConflict, "Managed PostgreSQL predecessor state is ambiguous")
	}
	absent, err := observeManagedRestoreAbsence(ctx, commands, scope, census)
	if err != nil {
		return false, nil, err
	}
	return false, &absent, nil
}

// A missing primary still requires the installed proxy's exact route,
// network and alias, plus a positive Docker and storage census.
func observeManagedRestoreAbsence(ctx context.Context, commands runner.Runner,
	scope backingchange.ManagedPostgresPredecessorAbsence, census *Executor,
) (_ backingchange.ManagedPostgresAbsenceObservation, resultErr error) {
	var zero backingchange.ManagedPostgresAbsenceObservation
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	topology := scope.Topology
	target := managedPostgresMissingAbsenceTarget(topology)
	managed := &managedAbsence{
		selected:          backingproxy.Selection{Proxy: backingproxy.Runtime(topology.Proxy)},
		transition:        backingendpoint.ManagedTransition{Before: topology.Route},
		checkMissing:      func(ctx context.Context) error { return proxy.ObserveMissingPostgresTopology(ctx, topology) },
		additionalVolumes: managedPostgresMissingAdditionalVolumes(scope),
		adoptionHolder:    scope.AdoptionHolder,
	}
	proof, err := census.proveAbsence(ctx, target, managed, nil)
	if err != nil {
		return zero, err
	}
	observed := backingchange.ManagedPostgresAbsenceObservation{PriorContainerID: proof.PriorContainerID,
		ConsumerDockerID: proof.ConsumerDockerID, PrivateDockerID: proof.PrivateDockerID, ProxyContainerID: proof.InactiveProxyID,
		ProxyEpoch: proof.InactiveProxyEpoch, ObservedVolumeIDs: proof.ObservedVolumeIDs, ObservedAt: time.Now().UTC()}
	if err := observed.Validate(scope); err != nil {
		return zero, err
	}
	return observed, nil
}
