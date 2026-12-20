package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func inspectDormantManagedBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	expected ensuredNetwork,
	start time.Time,
) (string, error) {
	return inspectDormantManagedBridgeWithin(ctx, taskRunner, expected, start, time.Now())
}

func inspectDormantManagedBridgeWithin(
	ctx context.Context,
	taskRunner runner.Runner,
	expected ensuredNetwork,
	start, finish time.Time,
) (string, error) {
	list, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable, Args: []string{
		"network", "ls", "--no-trunc", "--filter", "name=^" + expected.Name + "$", "--format", "{{.ID}} {{.Name}}",
	}})
	if err != nil {
		return "", err
	}
	defer clear(list.Stdout)
	fields := strings.Fields(string(list.Stdout))
	if len(fields) == 0 {
		return "", nil
	}
	if len(fields) != 2 || fields[1] != expected.Name || !validOwnedNetworkID(fields[0]) {
		return "", invalidManagedPostgresDormant()
	}
	id := fields[0]
	observed, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", "{{json .}}", id}})
	if err != nil {
		return "", err
	}
	defer clear(observed.Stdout)
	var actual struct {
		inspectedOwnedNetwork
		Created    time.Time
		Scope      string
		Ingress    bool
		ConfigOnly bool
		Containers map[string]json.RawMessage
	}
	if json.Unmarshal(observed.Stdout, &actual) != nil || actual.ID != id || actual.Created.Before(start) ||
		actual.Created.After(finish) || actual.Scope != "local" || actual.Ingress || actual.ConfigOnly ||
		len(actual.Containers) != 0 || !ownedNetworkMatches(actual.inspectedOwnedNetwork, expected) {
		return "", invalidManagedPostgresDormant()
	}
	return id, nil
}

func createDormantManagedBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	expected ensuredNetwork,
) (string, error) {
	pool := expected.IPAM.Config[0]
	args := []string{"network", "create", "--driver", "bridge", "--subnet", pool.Subnet, "--gateway", pool.Gateway}
	if expected.Internal {
		args = append(args, "--internal")
	}
	labels := make([]string, 0, len(expected.Labels))
	for key := range expected.Labels {
		labels = append(labels, key)
	}
	sort.Strings(labels)
	for _, key := range labels {
		args = append(args, "--label", key+"="+expected.Labels[key])
	}
	result, err := runEntryCommand(
		ctx,
		taskRunner,
		runner.RunCmdOpts{Name: DockerExecutable, Args: append(args, expected.Name)},
	)
	defer clear(result.Stdout)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(result.Stdout))
	if !validOwnedNetworkID(id) {
		return "", invalidManagedPostgresDormant()
	}
	return id, nil
}

func inspectDormantManagedDataVolume(
	ctx context.Context,
	taskRunner runner.Runner,
	spec managedPostgresDormantSpec,
) (string, error) {
	actual, present, failure, err := inspectManagedComposeVolume(ctx, taskRunner, spec.data.DockerName)
	if err != nil {
		return "", err
	}
	if failure != nil {
		return "", invalidManagedPostgresDormant()
	}
	if !present {
		return "", nil
	}
	device := filepath.Join(spec.artifact.AuthorizedVolumeDir, spec.data.ComposeName)
	if !managedVolumeMatches(actual, spec.data, device, spec.artifact.ProjectName) {
		return "", invalidManagedPostgresDormant()
	}
	return spec.data.DockerName, nil
}

func inspectManagedPostgresDormantProject(
	ctx context.Context,
	taskRunner runner.Runner,
	spec managedPostgresDormantSpec,
) error {
	projectFilter := "label=com.docker.compose.project=" + spec.artifact.ProjectName
	environmentFilter := "label=com.groundplane.environment-id=" + spec.plan.EnvironmentID
	for _, filter := range []string{projectFilter, environmentFilter} {
		result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable, Args: []string{
			"container", "ls", "--all", "--no-trunc", "--filter", filter,
			"--format", "{{.ID}} {{.Label \"com.docker.compose.project\"}} {{.Label \"com.docker.compose.service\"}}",
		}})
		if err != nil {
			return err
		}
		lines := strings.Split(strings.TrimSpace(string(result.Stdout)), "\n")
		clear(result.Stdout)
		seen := make(map[string]bool, 2)
		for _, line := range lines {
			fields := strings.Fields(line)
			if len(fields) == 0 && len(lines) == 1 {
				break
			}
			if len(fields) != 3 || !validComponentContainerID(fields[0]) || fields[1] != spec.artifact.ProjectName ||
				fields[2] != spec.primary.ComposeName && fields[2] != spec.proxy.ComposeName || seen[fields[2]] {
				return invalidManagedPostgresDormant()
			}
			seen[fields[2]] = true
		}
	}
	return nil
}

const dormantManagedContainerFormat = `{"Id":{{json .Id}},"Image":{{json .Image}},"ImageRef":{{json .Config.Image}},` +
	`"Labels":{{json .Config.Labels}},"Created":{{json .Created}},"State":{{json .State}},"Mounts":{{json .Mounts}},` +
	`"Network":{{json .HostConfig.NetworkMode}},"SandboxID":{{json .NetworkSettings.SandboxID}},` +
	`"SandboxKey":{{json .NetworkSettings.SandboxKey}},"Networks":{{json .NetworkSettings.Networks}},` +
	`"Ports":{{json .NetworkSettings.Ports}},"Bindings":{{json .HostConfig.PortBindings}},` +
	`"Privileged":{{json .HostConfig.Privileged}},"PublishAllPorts":{{json .HostConfig.PublishAllPorts}},` +
	`"RestartName":{{json .HostConfig.RestartPolicy.Name}},"RestartCount":{{json .RestartCount}}}`

func inspectDormantManagedContainer(ctx context.Context, taskRunner runner.Runner, spec managedPostgresDormantSpec,
	service *agentpb.ComposeService, hash [sha256.Size]byte, start time.Time, networks map[string]string,
) (string, error) {
	actual, err := inspectManagedProvisionContainer(ctx, taskRunner, spec, service, hash, start)
	if err != nil || actual.ID == "" {
		return "", err
	}
	if !neverStartedPostgres(actual.State) ||
		!spec.hasInactiveProvisionAttachments(actual, service == spec.primary, networks) {
		return "", invalidManagedPostgresDormant()
	}
	if service == spec.proxy {
		if err := confirmManagedPostgresProxyConfig(ctx, actual.ID, spec.plan.Route, false); err != nil {
			return "", err
		}
	}
	return actual.ID, nil
}

func (spec managedPostgresDormantSpec) hasInactiveProvisionAttachments(actual managedProvisionContainer, primary bool,
	networks map[string]string,
) bool {
	upstream := dormantPostgresAttachment{address: spec.plan.ProxyIP, dockerID: networks[spec.upstream.Name]}
	if primary {
		upstream.address = spec.plan.Route.Upstream
	}
	approved := map[string]dormantPostgresAttachment{spec.upstream.Name: upstream}
	if !primary {
		approved[spec.consumer.Name] = dormantPostgresAttachment{dockerID: networks[spec.consumer.Name]}
	}
	return inactivePostgresAttachments(actual.dormantPostgresContainer, approved)
}

type managedProvisionContainer struct {
	dormantPostgresContainer
	Created         time.Time
	Bindings        map[string][]json.RawMessage
	Privileged      bool
	PublishAllPorts bool
	RestartName     string
	RestartCount    int
}

func inspectManagedProvisionContainer(ctx context.Context, taskRunner runner.Runner, spec managedPostgresDormantSpec,
	service *agentpb.ComposeService, hash [sha256.Size]byte, start time.Time,
) (managedProvisionContainer, error) {
	var zero managedProvisionContainer
	ids, err := listDormantDatabaseContainers(ctx, taskRunner, spec.artifact.ProjectName, service.ComposeName)
	if err != nil || len(ids) == 0 {
		return zero, err
	}
	id := ids[0]
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", dormantManagedContainerFormat, id}})
	if err != nil {
		return zero, err
	}
	defer clear(result.Stdout)
	var actual managedProvisionContainer
	imageID := spec.localImageID(service)
	if json.Unmarshal(result.Stdout, &actual) != nil ||
		actual.ID != id || actual.Image != imageID || actual.ImageRef != service.ImageReference ||
		actual.Labels["com.docker.compose.config-hash"] != hex.EncodeToString(hash[:]) ||
		actual.Labels["com.docker.compose.project"] != spec.artifact.ProjectName ||
		actual.Labels["com.docker.compose.service"] != service.ComposeName || !hasAllExpectedLabels(actual.Labels, service.ExpectedLabels) ||
		actual.Created.Before(start) || actual.Created.After(time.Now()) || actual.State == nil ||
		actual.Privileged || actual.PublishAllPorts || actual.RestartName != "unless-stopped" || actual.RestartCount != 0 ||
		len(actual.Bindings) != 0 {
		return zero, invalidManagedPostgresDormant()
	}
	if service.ServiceId == spec.plan.PrimaryID {
		primary := dormantPostgresSpec{artifact: spec.artifact, service: service, data: spec.data, socket: spec.socket,
			tools: spec.tools, image: imageID, network: spec.upstream.Name}
		if !matchesPostgresRestoreContainer(actual.dormantPostgresContainer, primary, id, hash) {
			return zero, invalidManagedPostgresDormant()
		}
		return actual, nil
	}
	if !validManagedPostgresProxyMounts(actual.Mounts) {
		return zero, invalidManagedPostgresDormant()
	}
	return actual, nil
}
