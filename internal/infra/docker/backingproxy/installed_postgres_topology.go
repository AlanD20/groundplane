package backingproxy

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ObserveInstalledPostgresTopology reads the exact stable listener and its
// closed private bridge. The caller must independently verify the primary's
// committed Compose artifact and managed data volume. No route or runtime is
// created, restarted or modified by this observer.
func (executor *Executor) ObserveInstalledPostgresTopology(
	ctx context.Context,
	topology backingchange.ManagedPostgresTopology,
) ([]byte, error) {
	return executor.observeInstalledPostgresTopology(ctx, topology, nil)
}

// ObservePostgresRollbackTopology permits the exact retained, fenced original
// to keep its configured spare address. It must have no live bridge endpoint.
func (executor *Executor) ObservePostgresRollbackTopology(
	ctx context.Context,
	current, original backingchange.ManagedPostgresTopology,
	stoppedAt time.Time,
) ([]byte, error) {
	if !matchesPostgresRollbackTopology(current, original, stoppedAt) {
		return nil, invalidInstalledPostgresTopology()
	}
	return executor.observeInstalledPostgresTopology(
		ctx,
		current,
		&retainedPostgresBridgeConfig{original: original, stoppedAt: stoppedAt},
	)
}

func matchesPostgresRollbackTopology(
	current, original backingchange.ManagedPostgresTopology,
	stoppedAt time.Time,
) bool {
	return original.Validate() == nil && original.HostID == current.HostID && original.ServiceID == current.ServiceID &&
		original.Primary.ProjectID == current.Primary.ProjectID && original.Primary.EnvironmentID == current.Primary.EnvironmentID &&
		original.Proxy == current.Proxy && original.UpstreamNetwork == current.UpstreamNetwork &&
		original.UpstreamSubnet == current.UpstreamSubnet && original.Primary.ContainerID != current.Primary.ContainerID &&
		original.Primary.ContainerID != current.Proxy.ContainerID && original.Route.Upstream == current.SpareIP &&
		original.SpareIP == current.Route.Upstream && original.Route.Generation+1 == current.Route.Generation &&
		stoppedAt.After(original.Primary.StartedAt)
}

func (executor *Executor) observeInstalledPostgresTopology(
	ctx context.Context,
	topology backingchange.ManagedPostgresTopology,
	retained *retainedPostgresBridgeConfig,
) ([]byte, error) {
	if ctx == nil || !topology.ObservedAt.IsZero() || topology.Validate() != nil {
		return nil, invalidInstalledPostgresTopology()
	}
	ctx, cancel := context.WithTimeout(ctx, observationLimit)
	defer cancel()
	target := topology.Primary
	selected := Selection{
		ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID, Proxy: Runtime(topology.Proxy),
		Destination: Runtime{ContainerID: target.ContainerID, StartedAt: target.StartedAt, ImageID: target.ImageID,
			ServiceID: target.ServiceID, ComposeName: target.ComposeName, AppliedPlanID: target.AppliedPlanID,
			RenderGeneration: target.RenderGeneration},
		DestinationEndpointID: topology.PrimaryEndpointID,
		ConsumerNetwork:       Network(topology.ConsumerNetwork),
		ConsumerEndpointID:    topology.ConsumerEndpointID,
		ConsumerIP:            topology.ConsumerIP,
		UpstreamNetwork:       Network(topology.UpstreamNetwork),
	}
	if err := executor.attestInstalledPostgresTopology(ctx, selected, topology, retained); err != nil {
		return nil, err
	}
	readback, err := executor.run(
		ctx,
		nil,
		[]string{"container", "exec", topology.Proxy.ContainerID, "sh", "-ec", serviceproxy.EnvoyObservation},
	)
	if err != nil {
		return nil, err
	}
	digest, _ := hex.DecodeString(topology.ConfigSHA256)
	converged, err := serviceproxy.VerifyEnvoyObservation(readback, digest)
	if err != nil || !converged {
		clear(readback)
		return nil, invalidInstalledPostgresTopology()
	}
	if err := executor.attestInstalledPostgresTopology(ctx, selected, topology, retained); err != nil {
		clear(readback)
		return nil, err
	}
	return readback, nil
}

func (executor *Executor) attestInstalledPostgresTopology(
	ctx context.Context,
	selected Selection,
	topology backingchange.ManagedPostgresTopology,
	retained *retainedPostgresBridgeConfig,
) error {
	if err := executor.attestProxy(ctx, selected, topology.ServiceID); err != nil {
		return err
	}
	if err := executor.attestDestination(ctx, selected, topology.Route.Upstream); err != nil {
		return err
	}
	network, err := executor.readPrivateUpstream(ctx, selected, topology.Route.Upstream, topology.SpareIP, retained)
	if err != nil {
		return err
	}
	if network.subnet != topology.UpstreamSubnet || network.proxyAddress != topology.ProxyUpstreamIP ||
		network.proxyEndpoint != topology.ProxyUpstreamEndpointID || network.servingID != topology.Primary.ContainerID ||
		network.servingEndpoint != topology.PrimaryEndpointID {
		return invalidInstalledPostgresTopology()
	}
	return ctx.Err()
}

func invalidInstalledPostgresTopology() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL installed proxy or owned private endpoints differ from the captured topology",
	)
}
