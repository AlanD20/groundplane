package composehelper

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (runtime *adoptionRuntime) verifyAdoptionAttachments(container managedProvisionContainer, primary bool) error {
	selected, plan := runtime.incumbent.plan.Preflight, runtime.incumbent.plan
	upstream := container.Networks[runtime.upstream.Name]
	if upstream == nil || upstream.NetworkID != runtime.upstreamID || !validOwnedNetworkID(upstream.EndpointID) ||
		upstream.GlobalIPv6Address != "" {
		return invalidManagedPostgresAdoptionCustody()
	}
	if primary {
		if len(container.Networks) != 1 || upstream.IPAddress != plan.PrimaryUpstreamIP.String() {
			return invalidManagedPostgresAdoptionCustody()
		}
		return nil
	}
	consumer := container.Networks[runtime.consumer]
	if len(container.Networks) != 2 || upstream.IPAddress != plan.ProxyUpstreamIP.String() ||
		consumer == nil || consumer.NetworkID != selected.ConsumerDockerID || !validOwnedNetworkID(consumer.EndpointID) ||
		consumer.EndpointID == selected.ConsumerEndpointID || consumer.GlobalIPv6Address != "" ||
		consumer.IPAddress != selected.ConsumerIP.String() {
		return invalidManagedPostgresAdoptionCustody()
	}
	return nil
}

func (runtime *adoptionRuntime) readHealthyAdoptionPrimary(ctx context.Context, commands runner.Runner,
	boot time.Time,
) (postgres16protocol.RecoveryCatalogPrimary, error) {
	var zero postgres16protocol.RecoveryCatalogPrimary
	primary, err := readPostgresRecoveryCatalogRow[postgres16protocol.RecoveryCatalogPrimary](
		func(query string) ([]byte, error) {
			return runPostgresRecoveryCatalogQuery(ctx, commands, runtime.primaryID, query)
		},
		postgresRecoveryCatalogPrimarySQL,
	)
	prior := runtime.incumbent.plan.Preflight.Primary
	if err != nil {
		return zero, err
	}
	if primary.Validate() != nil || primary.SystemID != prior.SystemID ||
		primary.ServerVersion != prior.ServerVersion ||
		!primary.PostmasterStartedAt.After(prior.PostmasterStartedAt) ||
		primary.PostmasterStartedAt.Before(boot.Add(-2*time.Second)) ||
		primary.PostmasterStartedAt.After(time.Now()) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	return primary, nil
}

func (runtime *adoptionRuntime) readAdoptionTopology(ctx context.Context, commands runner.Runner,
) (backingchange.ManagedPostgresTopology, error) {
	var zero backingchange.ManagedPostgresTopology
	primary, err := runtime.readAdoptionContainer(ctx, commands, true)
	if err != nil {
		return zero, err
	}
	proxy, err := runtime.readAdoptionContainer(ctx, commands, false)
	if err != nil {
		return zero, err
	}
	if !matchesAdoptionRetainedBoot(primary, runtime.primaryID, runtime.primaryBoot) ||
		!matchesAdoptionRetainedBoot(proxy, runtime.proxyID, runtime.proxyBoot) ||
		runtime.verifyAdoptionAttachments(
			primary,
			true,
		) != nil || runtime.verifyAdoptionAttachments(proxy, false) != nil {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	if err := verifyPostgresRestoreAttachments(ctx, commands, runtime.primarySpec, primary.ID); err != nil {
		return zero, err
	}
	restart, err := readPostgresReplicationCurrentRestartPolicy(ctx, commands, primary.ID)
	if err != nil {
		return zero, err
	}
	input, plan, approved := runtime.input, runtime.incumbent.plan, runtime.approved
	original, selected := runtime.incumbent.prior.Target, plan.Preflight
	topology := backingchange.ManagedPostgresTopology{
		ServiceID:         original.ServiceID,
		OwnerHeadRevision: input.OwnerHeadRevision,
		RenderGeneration:  approved.RenderGeneration,
		HostID:            input.Custody.Attempt.Executor.HostID,
		Primary: backingchange.FenceTarget{
			Engine:           backingchange.Postgres,
			ContainerID:      primary.ID,
			ImageID:          primary.Image,
			StartedAt:        runtime.primaryBoot,
			ProjectID:        original.ProjectID,
			EnvironmentID:    original.EnvironmentID,
			ServiceID:        approved.PrimaryServiceID,
			ComposeName:      approved.PrimaryName,
			AppliedPlanID:    plan.Review.ID,
			RenderGeneration: approved.RenderGeneration,
			DataVolumeID:     original.DataVolumeID,
			DataVolumeKey:    original.DataVolumeKey,
			RestartPolicy:    restart,
		},
		PrimaryStorage:        selected.Storage,
		PrimaryArtifactID:     input.PrimaryReference.ID,
		PrimaryArtifactSHA256: input.PrimaryReference.SHA256,
		Proxy: backingchange.ManagedEndpointProxy{
			ContainerID:      proxy.ID,
			ImageID:          proxy.Image,
			StartedAt:        runtime.proxyBoot,
			ServiceID:        approved.ProxyServiceID,
			ComposeName:      approved.ProxyName,
			AppliedPlanID:    plan.Review.ID,
			RenderGeneration: approved.RenderGeneration,
		},
		PrimaryEndpointID: primary.Networks[runtime.upstream.Name].EndpointID,
		ConsumerNetwork: backingchange.ManagedEndpointNetwork{
			ID:       selected.ConsumerNetworkID,
			DockerID: selected.ConsumerDockerID,
		},
		ConsumerEndpointID: proxy.Networks[runtime.consumer].EndpointID,
		ConsumerIP:         selected.ConsumerIP,
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{
			ID:       plan.UpstreamNetworkID,
			DockerID: runtime.upstreamID,
		},
		UpstreamSubnet:          plan.UpstreamSubnet,
		ProxyUpstreamEndpointID: proxy.Networks[runtime.upstream.Name].EndpointID,
		ProxyUpstreamIP:         plan.ProxyUpstreamIP,
		SpareIP:                 plan.SpareIP,
		Port:                    backingchange.ManagedPostgresPort,
		Route:                   approved.Route,
		ConfigSHA256:            hex.EncodeToString(runtime.proxy.Services[0].GetProxyConfigSha256()),
	}
	if topology.Validate() != nil {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	return topology, nil
}

func matchesAdoptionRetainedBoot(container managedProvisionContainer, id string, boot time.Time) bool {
	state := container.State
	return id != "" && container.ID == id && state != nil && state.Running && state.Status == "running" &&
		state.PID > 0 && !state.Paused && !state.Restarting && !state.Dead && !state.OOMKilled && state.StartedAt.Equal(boot)
}

func (runtime *adoptionRuntime) observeServing(
	ctx context.Context,
	commands runner.Runner,
	fence *backingfence.Executor,
) (result ManagedPostgresAdoptionRuntimeObservation, resultErr error) {
	var zero ManagedPostgresAdoptionRuntimeObservation
	executor, err := backingproxy.New(runtime.agentCommands)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			clear(result.EnvoyReadback)
			result = zero
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	topology, err := runtime.readAdoptionTopology(ctx, commands)
	if err != nil {
		return zero, err
	}
	sql, err := runtime.readHealthyAdoptionPrimary(ctx, commands, runtime.primaryBoot)
	if err != nil {
		return zero, err
	}
	envoy, err := executor.ObserveInstalledPostgresTopology(ctx, topology)
	if err != nil {
		return zero, err
	}
	accepted := false
	defer func() {
		if !accepted || resultErr != nil {
			clear(envoy)
		}
	}()
	probe, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 1024,
		Args: []string{"container", "exec", "--user=70:70", runtime.primaryID, "/usr/local/bin/pg_isready",
			"--host=" + runtime.incumbent.plan.ProxyUpstreamIP.String(), "--port=5432",
			"--username=postgres", "--dbname=postgres", "--timeout=2", "--quiet"}})
	clear(probe.Stdout)
	if err != nil {
		return zero, err
	}
	again, err := runtime.readHealthyAdoptionPrimary(ctx, commands, runtime.primaryBoot)
	if err != nil || again != sql {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	after, err := runtime.readAdoptionTopology(ctx, commands)
	if err != nil || after != topology {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	if fence != nil {
		if err := runtime.confirmRetained(ctx, commands, fence); err != nil {
			return zero, err
		}
		if err := runtime.confirmPrimaryMountCustody(ctx, commands); err != nil {
			return zero, err
		}
		proxyPolicy, err := readPostgresReplicationCurrentRestartPolicy(ctx, commands, runtime.proxyID)
		if err != nil || topology.Primary.RestartPolicy != runtime.incumbent.prior.Target.RestartPolicy ||
			proxyPolicy != (backingchange.RestartPolicy{Name: "unless-stopped"}) {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
	}
	topology.ObservedAt = time.Now().UTC()
	if !topology.ObservedAt.Before(runtime.input.Custody.Attempt.Deadline) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	if _, err := backingchange.CaptureManagedPostgresInstallationEvidence(
		topology,
		runtime.input.Custody.Attempt.Input.ID,
		envoy,
	); err != nil {
		return zero, err
	}
	accepted = true
	return ManagedPostgresAdoptionRuntimeObservation{
		Topology:      topology,
		Primary:       sql,
		StableAlias:   runtime.incumbent.plan.Preflight.StableAlias,
		EnvoyReadback: envoy,
	}, nil
}

func (runtime *adoptionRuntime) adoptionProxyReady(ctx context.Context, commands runner.Runner) bool {
	result, err := runEntryCommand(
		ctx,
		commands,
		runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: int64(serviceproxy.MaximumObservationBytes),
			Args: []string{"container", "exec", runtime.proxyID, "sh", "-ec", serviceproxy.EnvoyObservation}},
	)
	defer clear(result.Stdout)
	if err != nil {
		return false
	}
	ready, err := serviceproxy.VerifyEnvoyObservation(result.Stdout, runtime.proxy.Services[0].GetProxyConfigSha256())
	return err == nil && ready
}
