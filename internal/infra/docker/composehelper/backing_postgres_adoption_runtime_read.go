package composehelper

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func (runtime *adoptionRuntime) readUpstream(
	ctx context.Context,
	commands runner.Runner,
	requireKnownMembers bool,
) (string, error) {
	list, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, Args: []string{
		"network", "ls", "--no-trunc", "--filter", "name=^" + runtime.upstream.Name + "$", "--format", "{{.ID}} {{.Name}}",
	}})
	defer clear(list.Stdout)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(list.Stdout))
	if len(fields) == 0 {
		return "", nil
	}
	if len(fields) != 2 || fields[1] != runtime.upstream.Name || !validOwnedNetworkID(fields[0]) {
		return "", invalidManagedPostgresAdoptionCustody()
	}
	read, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, Args: []string{
		"network", "inspect", "--format", "{{json .}}", fields[0],
	}})
	defer clear(read.Stdout)
	if err != nil {
		return "", err
	}
	var network struct {
		postgresAdoptionBridge
		Created             time.Time
		Ingress, ConfigOnly bool
	}
	if json.Unmarshal(read.Stdout, &network) != nil || network.ID != fields[0] || network.Scope != "local" ||
		network.Created.Before(runtime.input.FenceReport.ObservedAt) || network.Ingress || network.ConfigOnly ||
		!ownedNetworkMatches(network.inspectedOwnedNetwork, runtime.upstream) ||
		network.Labels["com.groundplane.tenant-id"] != "" || len(network.Containers) > 2 {
		return "", invalidManagedPostgresAdoptionCustody()
	}
	if requireKnownMembers {
		for id, member := range network.Containers {
			address, err := netip.ParsePrefix(member.IPv4Address)
			if err != nil || !validOwnedNetworkID(member.EndpointID) || member.IPv6Address != "" ||
				id != runtime.primaryID && id != runtime.proxyID ||
				id == runtime.primaryID && address.Addr() != runtime.incumbent.plan.PrimaryUpstreamIP ||
				id == runtime.proxyID && address.Addr() != runtime.incumbent.plan.ProxyUpstreamIP {
				return "", invalidManagedPostgresAdoptionCustody()
			}
		}
		for _, started := range []struct {
			id   string
			boot time.Time
		}{{runtime.primaryID, runtime.primaryBoot}, {runtime.proxyID, runtime.proxyBoot}} {
			if !started.boot.IsZero() && network.Containers[started.id].EndpointID == "" {
				return "", invalidManagedPostgresAdoptionCustody()
			}
		}
	}
	return network.ID, ctx.Err()
}

func (runtime *adoptionRuntime) readAdoptionContainer(
	ctx context.Context,
	commands runner.Runner,
	primary bool,
) (managedProvisionContainer, error) {
	var zero managedProvisionContainer
	artifact, image, hash := runtime.proxy, runtime.incumbent.plan.ProxyImageID, runtime.proxyHash
	if primary {
		artifact, image, hash = runtime.primary, runtime.primarySpec.image, runtime.primaryHash
	}
	service := artifact.Services[0]
	ids, err := listDormantDatabaseContainers(ctx, commands, artifact.ProjectName, service.ComposeName)
	if err != nil || len(ids) == 0 {
		return zero, err
	}
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, Args: []string{
		"container", "inspect", "--format", dormantManagedContainerFormat, ids[0],
	}})
	defer clear(result.Stdout)
	if err != nil {
		return zero, err
	}
	var actual managedProvisionContainer
	if json.Unmarshal(result.Stdout, &actual) != nil || actual.ID != ids[0] || actual.Image != image ||
		actual.ImageRef != service.GetImageReference() || !hasAllExpectedLabels(actual.Labels, service.ExpectedLabels) ||
		actual.Labels["com.docker.compose.config-hash"] != hex.EncodeToString(hash[:]) ||
		actual.Labels["com.docker.compose.project"] != artifact.ProjectName ||
		actual.Labels["com.docker.compose.service"] != service.ComposeName || actual.Privileged || actual.PublishAllPorts ||
		actual.RestartCount != 0 || actual.State == nil ||
		actual.Created.Before(runtime.input.FenceReport.ObservedAt) || actual.Created.After(time.Now()) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	for _, bindings := range actual.Bindings {
		if len(bindings) != 0 {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
	}
	if primary {
		if !matchesPostgresRestoreContainer(actual.dormantPostgresContainer, runtime.primarySpec, actual.ID, hash) {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
	} else if !validManagedPostgresProxyMounts(actual.Mounts) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	return actual, ctx.Err()
}

func (runtime *adoptionRuntime) confirmDormantContainer(
	ctx context.Context,
	commands runner.Runner,
	primary bool,
) error {
	actual, err := runtime.readAdoptionContainer(ctx, commands, primary)
	if err != nil {
		return err
	}
	if !runtime.isDormantContainer(actual, primary) {
		return invalidManagedPostgresAdoptionCustody()
	}
	if primary && actual.ID != runtime.primaryID || !primary && actual.ID != runtime.proxyID {
		return invalidManagedPostgresAdoptionCustody()
	}
	return nil
}

func (runtime *adoptionRuntime) isDormantContainer(actual managedProvisionContainer, primary bool) bool {
	return neverStartedPostgres(actual.State) && actual.RestartName == "no" &&
		runtime.hasInactiveAdoptionAttachments(actual.dormantPostgresContainer, primary)
}

func (runtime *adoptionRuntime) hasInactiveAdoptionAttachments(container dormantPostgresContainer, primary bool) bool {
	plan := runtime.incumbent.plan
	upstream := dormantPostgresAttachment{address: plan.ProxyUpstreamIP, dockerID: runtime.upstreamID}
	if primary {
		upstream.address = plan.PrimaryUpstreamIP
	}
	approved := map[string]dormantPostgresAttachment{runtime.upstream.Name: upstream}
	if !primary {
		approved[runtime.consumer] = dormantPostgresAttachment{
			address:  plan.Preflight.ConsumerIP,
			dockerID: plan.Preflight.ConsumerDockerID,
		}
	}
	return inactivePostgresAttachments(container, approved)
}

func (runtime *adoptionRuntime) readStage(ctx context.Context, commands runner.Runner, step adoptionRuntimeStage,
	grant executionplan.ManagedPostgresAdoptionRuntimeGrant,
) (string, time.Time, error) {
	switch step {
	case executionplan.ManagedPostgresAdoptionCreateUpstream:
		id, err := runtime.readUpstream(ctx, commands, grant.Fresh)
		return id, time.Time{}, err
	case executionplan.ManagedPostgresAdoptionCreateSocket:
		present, err := inspectPostgresSocketVolume(ctx, commands, *runtime.primarySpec.socket)
		if err != nil || !present {
			return "", time.Time{}, err
		}
		return runtime.primarySpec.socket.DockerName(), time.Time{}, nil
	case executionplan.ManagedPostgresAdoptionCreatePrimary, executionplan.ManagedPostgresAdoptionCreateProxy:
		primary := step == executionplan.ManagedPostgresAdoptionCreatePrimary
		container, err := runtime.readAdoptionContainer(ctx, commands, primary)
		if err != nil || container.ID == "" {
			return "", time.Time{}, err
		}
		if grant.Saved == nil && !runtime.isDormantContainer(container, primary) {
			return "", time.Time{}, invalidManagedPostgresAdoptionCustody()
		}
		if primary {
			if err := verifyPostgresAdditionalVolumeAttachments(ctx, commands, runtime.primarySpec, container.ID); err != nil {
				return "", time.Time{}, err
			}
		} else {
			if err := confirmManagedPostgresProxyConfig(ctx, container.ID, runtime.approved.Route, false); err != nil {
				return "", time.Time{}, err
			}
		}
		return container.ID, time.Time{}, nil
	default:
		start := step == executionplan.ManagedPostgresAdoptionStartPrimary ||
			step == executionplan.ManagedPostgresAdoptionStartProxy
		primary := step == executionplan.ManagedPostgresAdoptionStartPrimary ||
			step == executionplan.ManagedPostgresAdoptionEnablePrimaryRestart
		return runtime.readStartedStage(ctx, commands, grant, primary, start)
	}
}

func (runtime *adoptionRuntime) readStartedStage(ctx context.Context, commands runner.Runner,
	grant executionplan.ManagedPostgresAdoptionRuntimeGrant,
	primary, start bool,
) (string, time.Time, error) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		id, boot, err := runtime.readAdoptionBoot(ctx, commands, grant, primary, start)
		if err != nil || id != "" || !start {
			return id, boot, err
		}
		select {
		case <-ctx.Done():
			return "", time.Time{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (runtime *adoptionRuntime) readAdoptionBoot(ctx context.Context, commands runner.Runner,
	grant executionplan.ManagedPostgresAdoptionRuntimeGrant,
	primary, start bool,
) (string, time.Time, error) {
	container, err := runtime.readAdoptionContainer(ctx, commands, primary)
	if err != nil {
		return "", time.Time{}, err
	}
	containerID, existingBoot := runtime.proxyID, runtime.proxyBoot
	policy := backingchange.RestartPolicy{Name: "unless-stopped"}
	if primary {
		containerID, existingBoot = runtime.primaryID, runtime.primaryBoot
		policy = runtime.incumbent.prior.Target.RestartPolicy
	}
	if container.ID == "" || container.ID != containerID {
		return "", time.Time{}, invalidManagedPostgresAdoptionCustody()
	}
	state := container.State
	boot := state.StartedAt.UTC()
	if !state.Running || state.Status != "running" || state.PID <= 0 || state.Paused || state.Restarting ||
		state.Dead ||
		state.OOMKilled ||
		boot.IsZero() ||
		boot.Before(container.Created) ||
		boot.After(time.Now()) ||
		start && (boot.Before(grant.AdmittedAt) || !boot.Before(grant.ExpiresAt)) ||
		!start && !boot.Equal(existingBoot) {
		if start && runtime.isDormantContainer(container, primary) {
			return "", time.Time{}, nil
		}
		return "", time.Time{}, invalidManagedPostgresAdoptionCustody()
	}
	actualPolicy, err := readPostgresReplicationCurrentRestartPolicy(ctx, commands, containerID)
	if err != nil {
		return "", time.Time{}, err
	}
	disabled := backingchange.RestartPolicy{Name: "no"}
	if start && (actualPolicy != disabled && (grant.Saved == nil || actualPolicy != policy)) ||
		!start && actualPolicy != policy && actualPolicy != disabled {
		return "", time.Time{}, invalidManagedPostgresAdoptionCustody()
	}
	if !start && actualPolicy != policy || primary && (state.Health == nil || state.Health.Status != "healthy") {
		return "", time.Time{}, nil
	}
	if err := runtime.verifyAdoptionAttachments(container, primary); err != nil {
		return "", time.Time{}, err
	}
	if primary {
		if err := verifyPostgresAdditionalVolumeAttachments(ctx, commands, runtime.primarySpec, container.ID); err != nil {
			return "", time.Time{}, err
		}
	}
	if start && !primary && !runtime.adoptionProxyReady(ctx, commands) {
		return "", time.Time{}, nil
	}
	return containerID, boot, nil
}
