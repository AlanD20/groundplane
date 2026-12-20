package backingfence

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/network"
)

type ManagedProxyObservation interface {
	Inspect(
		context.Context,
		backingproxy.Selection,
		backingendpoint.ManagedTransition,
	) (backingendpoint.ManagedObservation, error)
}

type managedAbsence struct {
	selected               backingproxy.Selection
	transition             backingendpoint.ManagedTransition
	proxy                  ManagedProxyObservation
	checkMissing           func(context.Context) error
	dormant                *DormantCandidate
	restartPolicy          *backingchange.RestartPolicy
	expectedEpoch          uint64
	privateProxyIP         netip.Addr
	privateProxyEndpointID string
	allowReviewedSwitch    bool
	additionalVolumes      []AbsenceVolume
	attestCandidate        func(context.Context, string, string, []string) error
	adoptionHolder         *backingchange.ManagedPostgresAdoptionHolder
}

// ProveManagedAbsence allows the exact captured proxy to keep its stable alias
// while the primary is missing. The live and restart route must still point
// exclusively to the same unoccupied prior IPv4 address on the private bridge.
// The prepared candidate is reachable only at its distinct address.
func (executor *Executor) ProveManagedAbsence(
	ctx context.Context,
	target AbsenceTarget,
	selected backingproxy.Selection,
	transition backingendpoint.ManagedTransition,
	proxy ManagedProxyObservation,
) (AbsenceReceipt, error) {
	if proxy == nil || target.Candidate == nil || selected.ProjectID != target.ProjectID ||
		selected.EnvironmentID != target.EnvironmentID || transition.ServiceID != target.ServiceID ||
		selected.ConsumerNetwork.ID != target.ConsumerNetwork.ID || selected.ConsumerNetwork.DockerID != target.ConsumerNetwork.DockerID ||
		selected.UpstreamNetwork.ID != target.PrivateNetwork.ID || selected.UpstreamNetwork.DockerID != target.PrivateNetwork.DockerID ||
		!lowerHexID(selected.Proxy.ContainerID) || selected.Proxy.ContainerID == target.PriorContainerID ||
		selected.Proxy.ContainerID == target.Candidate.ContainerID || !sameCandidate(selected.Destination, *target.Candidate) {
		return AbsenceReceipt{}, errs.New(
			errs.KindValidationFailed,
			"managed database absence requires exact proxy, destination and transition authority",
		)
	}
	if _, err := transition.Seal(); err != nil {
		return AbsenceReceipt{}, err
	}
	return executor.proveAbsence(
		ctx,
		target,
		&managedAbsence{selected: selected, transition: transition, proxy: proxy},
		nil,
	)
}

func sameCandidate(runtime backingproxy.Runtime, target Target) bool {
	return runtime.ContainerID == target.ContainerID && runtime.ImageID == target.ImageID &&
		runtime.StartedAt.Equal(target.StartedAt) &&
		runtime.ServiceID == target.ServiceID &&
		runtime.ComposeName == target.ComposeName &&
		runtime.AppliedPlanID == target.AppliedPlanID &&
		runtime.RenderGeneration == target.RenderGeneration
}

func (managed *managedAbsence) verify(
	ctx context.Context,
	executor *Executor,
	target AbsenceTarget,
	consumer, private network.Inspect,
) error {
	proxyID := managed.selected.Proxy.ContainerID
	if _, present := consumer.Containers[proxyID]; !present {
		return errs.New(errs.KindStateConflict, "captured database proxy is missing from its consumer network")
	}
	if managed.checkMissing != nil {
		if target.Candidate != nil || len(private.Containers) != 1 || private.Containers[proxyID].EndpointID == "" {
			return errs.New(errs.KindStateConflict, "the missing database's private network has an unexpected occupant")
		}
		return managed.checkMissing(ctx)
	}
	if err := managed.verifyPrivateAddresses(private); err != nil {
		return err
	}
	observed, err := managed.proxy.Inspect(ctx, managed.selected, managed.transition)
	if err != nil {
		return err
	}
	active := managed.expectedEpoch
	converged := active != 0 && observed.Converged(active)
	if active == 0 && managed.restartPolicy != nil {
		converged = observed.Converged(managed.transition.Before.Generation) ||
			observed.Converged(managed.transition.After.Generation)
	} else if active == 0 {
		converged = observed.Converged(managed.transition.Before.Generation)
	}
	if managed.allowReviewedSwitch {
		before, after := managed.transition.Before.Generation, managed.transition.After.Generation
		converged = (observed.ActiveGeneration == before || observed.ActiveGeneration == after) &&
			(observed.RestartGeneration == before || observed.RestartGeneration == after) &&
			(observed.SavedGeneration == before || observed.SavedGeneration == after)
	}
	if !converged {
		return errs.New(
			errs.KindStateConflict,
			"database proxy no longer points exclusively to its missing prior destination",
		)
	}
	current, err := executor.censusNetwork(ctx, target, target.PrivateNetwork, true)
	if err != nil {
		return err
	}
	return managed.verifyPrivateAddresses(current)
}

func (managed *managedAbsence) verifyPrivateAddresses(private network.Inspect) error {
	proxyID := managed.selected.Proxy.ContainerID
	proxy, present := private.Containers[proxyID]
	if !present || managed.privateProxyEndpointID != "" &&
		(proxy.EndpointID != managed.privateProxyEndpointID || proxy.IPv4Address.Addr() != managed.privateProxyIP) {
		return errs.New(errs.KindStateConflict, "captured database proxy is missing from its private network")
	}
	if len(private.Containers) != 2 || len(private.IPAM.Config) != 1 ||
		ipam.ValidateUsableIPv4(private.IPAM.Config[0].Subnet, managed.transition.Before.Upstream) != nil ||
		ipam.ValidateUsableIPv4(private.IPAM.Config[0].Subnet, managed.transition.After.Upstream) != nil ||
		private.IPAM.Config[0].Gateway == managed.transition.Before.Upstream {
		return errs.New(
			errs.KindStateConflict,
			"managed database route targets are outside its private database subnet or the membership changed",
		)
	}
	for _, member := range private.Containers {
		if !member.IPv4Address.IsValid() || member.IPv4Address.Addr() == managed.transition.Before.Upstream {
			return errs.New(
				errs.KindStateConflict,
				"managed database proxy prior destination has an occupant or ambiguous address",
			)
		}
	}
	destination := private.Containers[managed.selected.Destination.ContainerID]
	if destination.IPv4Address.Addr() != managed.transition.After.Upstream ||
		managed.selected.DestinationEndpointID != "" &&
			destination.EndpointID != managed.selected.DestinationEndpointID {
		return errs.New(
			errs.KindStateConflict,
			"prepared database candidate does not own its distinct successor address",
		)
	}
	return nil
}
