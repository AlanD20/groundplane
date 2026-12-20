package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// StartPostgresReplicationServingCandidate verifies a single authorized start
// of the previously created container and the exact promoted cluster lineage.
// The Managed proxy remains on its prior route throughout. For Direct mode,
// starting on the approved consumer network is the maintenance cutover.
func StartPostgresReplicationServingCandidate(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateInput,
	creation executionplan.PostgresReplicationServingCreateGrant,
	grant executionplan.PostgresReplicationServingStartGrant,
) (report executionplan.PostgresReplicationServingStarted, resultErr error) {
	var zero executionplan.PostgresReplicationServingStarted
	pair, err := input.Private.open()
	storage, storageErr := input.Transferred.Reference(input.TransferGrant)
	created, createErr := grant.Created.Reference(creation, input.Transferred, input.Private.Intent.Standby)
	fence := input.Private.Fence
	standby := fence.Probe.Standby
	if ctx == nil || commands == nil || input.Storage.SeedExecutor == nil || fence.ConfirmClaim == nil ||
		err != nil || storageErr != nil || createErr != nil || pair.Plan.Operation != backingchange.ChangeRuntime ||
		!input.TransferGrant.Replay || input.TransferGrant.ShutdownGrant.Promotion.Intent != input.Private.Intent ||
		!creation.Replay || creation.Effect != input.Private.Intent.Effect || creation.StorageEvidence != storage || creation.StorageRevision != input.StorageRevision ||
		grant.Validate() != nil || grant.Effect != creation.Effect || grant.CreatedEvidence != created ||
		grant.AdmittedAt.After(time.Now()) || grant.ExpiresAt.After(standby.Scope.Attempt.Deadline) {
		return zero, invalidReplicationProbe()
	}
	target, err := postgresReplicationServingVolume(standby.Scope.VolumeRoot, pair)
	if err != nil {
		return zero, err
	}
	spec, files, err := openPostgresReplicationServingRuntime(input, pair, target)
	candidate := grant.Created.Candidate
	if err != nil || candidate.ArtifactID != spec.artifact.GetArtifactId() || candidate.LocalImageID != spec.image ||
		candidate.DataDockerName != spec.data.GetDockerName() {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := input.Private.bounded(ctx)
	defer cancel()
	local := postgresRollbackAgentRunner{Runner: commands}
	stopped, err := inspectPrivatePostgresStandby(ctx, local, standby)
	shutdown := input.TransferGrant.Shutdown
	if err != nil || !stopped.cleanlyExited() || !stopped.StartedAt.Equal(shutdown.StartedAt) ||
		!stopped.FinishedAt.Equal(shutdown.FinishedAt) {
		return zero, invalidReplicationProbe()
	}
	executor, err := backingfence.New(target.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			report, resultErr = zero, errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	var proxy *backingproxy.Executor
	if input.Managed != nil {
		proxy, err = backingproxy.New(commands)
		if err != nil {
			return zero, err
		}
		defer func() {
			if err := proxy.Close(); err != nil {
				report, resultErr = zero, errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
			}
		}()
	}
	serving := fence.Intent.Binding.Serving
	attest := func(ctx context.Context, state string) error {
		if err := confirmPostgresReplicationDistinctServingSocket(ctx, local, pair.Source.Target.ContainerID,
			candidate.ContainerID, spec.socket.DockerName()); err != nil {
			return err
		}
		if err := attestPostgresReplicationServingInputs(
			ctx,
			local,
			input,
			pair,
			target,
			spec,
			files,
			stopped,
			executor,
			true,
		); err != nil {
			return err
		}
		if err := confirmPostgresReplicationVolumeConsumers(
			ctx,
			local,
			candidate.DataDockerName,
			"",
			candidate.ContainerID,
			state,
		); err != nil {
			return err
		}
		if proxy != nil {
			prior := backingchange.ManagedPostgresTopology{
				Primary:           pair.Source.Target,
				PrimaryEndpointID: serving.EndpointID,
			}
			if err := verifyManagedPostgresStartProxy(ctx, proxy, pair.Plan, *input.Managed, prior); err != nil {
				return err
			}
			members := []string{input.Managed.Proxy.ContainerID}
			if state == "running" {
				members = append(members, candidate.ContainerID)
			}
			if err := verifyManagedReplicationServingMembers(ctx, local, serving.NetworkID, members); err != nil {
				return err
			}
		}
		return fence.ConfirmClaim(ctx, standby.Scope.Attempt)
	}
	if !grant.Replay {
		launch, expire := context.WithDeadline(ctx, grant.ExpiresAt)
		err = dispatchPostgresReplicationServingStart(
			launch,
			local,
			spec,
			input.Managed,
			serving.NetworkID,
			grant,
			attest,
		)
		expire()
		if err != nil {
			return zero, err
		}
	}
	read := func(ctx context.Context) (StartedPostgresRestore, error) {
		return inspectPostgresReplicationServingStarted(ctx, local, spec, input.Managed, serving, grant)
	}
	started, identity, err := verifyPostgresReplicationPrimary(
		ctx,
		local,
		candidate.ContainerID,
		shutdown.Checkpoint,
		read,
	)
	if err != nil {
		return zero, err
	}
	if err := attest(ctx, "running"); err != nil {
		return zero, err
	}
	if latest, err := read(ctx); err != nil || latest != started {
		return zero, invalidReplicationProbe()
	}
	address, err := netip.ParseAddr(started.Address)
	if err != nil {
		return zero, invalidReplicationProbe()
	}
	report = executionplan.PostgresReplicationServingStarted{
		GrantRevision:   grant.Revision,
		CreatedEvidence: created,
		StartedAt:       started.StartedAt,
		ObservedAt:      time.Now().UTC(),
		Network:         started.Network,
		NetworkID:       started.NetworkID,
		EndpointID:      started.EndpointID,
		Address:         address,
		Identity:        identity,
	}
	if err := report.Validate(grant, shutdown); err != nil {
		return zero, err
	}
	return report, ctx.Err()
}

func verifyManagedReplicationServingMembers(
	ctx context.Context,
	commands runner.Runner,
	networkID string,
	members []string,
) error {
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"network",
			"inspect",
			"--format",
			"{{json .Containers}}",
			networkID,
		}, CaptureLimitBytes: 16 * 1024})
	defer clear(result.Stdout)
	var observed map[string]json.RawMessage
	if err != nil || json.Unmarshal(result.Stdout, &observed) != nil || len(observed) != len(members) {
		return invalidReplicationProbe()
	}
	for _, member := range members {
		if _, attached := observed[member]; !attached {
			return invalidReplicationProbe()
		}
	}
	return nil
}

func dispatchPostgresReplicationServingStart(
	ctx context.Context,
	commands runner.Runner,
	spec dormantPostgresSpec,
	managed *backingchange.ManagedEndpointAuthority,
	networkID string,
	grant executionplan.PostgresReplicationServingStartGrant,
	attest func(context.Context, string) error,
) error {
	candidate := grant.Created.Candidate
	created, err := inspectPostgresReplicationServingCreated(
		ctx,
		commands,
		managed,
		spec,
		candidate.ContainerID,
		networkID,
		candidate.ConfigSHA256,
	)
	if err != nil || created != grant.Created.CreatedAt {
		return invalidReplicationProbe()
	}
	if err := attest(ctx, "created"); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// An interrupted Docker reply is reconciled by inspecting that exact
	// container and its PostgreSQL system identity. Never send another Start.
	result, _ := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "start", candidate.ContainerID}, CaptureLimitBytes: 1024})
	clear(result.Stdout)
	return nil
}

func inspectPostgresReplicationServingStarted(ctx context.Context, commands runner.Runner, spec dormantPostgresSpec,
	managed *backingchange.ManagedEndpointAuthority, serving backingchange.PostgresReplicationEndpoint,
	grant executionplan.PostgresReplicationServingStartGrant,
) (StartedPostgresRestore, error) {
	return inspectPostgresReplicationServingStartedWithPolicy(ctx, commands, spec, managed, serving, grant, nil)
}

func inspectPostgresReplicationServingStartedWithPolicy(
	ctx context.Context,
	commands runner.Runner,
	spec dormantPostgresSpec,
	managed *backingchange.ManagedEndpointAuthority,
	serving backingchange.PostgresReplicationEndpoint,
	grant executionplan.PostgresReplicationServingStartGrant,
	policy *backingchange.RestartPolicy,
) (StartedPostgresRestore, error) {
	var zero StartedPostgresRestore
	candidate := grant.Created.Candidate
	var actual managedPostgresStartedContainer
	var err error
	if policy == nil {
		actual, err = readManagedPostgresStartedContainer(ctx, commands, candidate.ContainerID)
	} else {
		actual, err = inspectPostgresReplicationRestartPolicy(ctx, commands, candidate.ContainerID, *policy)
	}
	if err != nil || actual.State == nil || !actual.Created.Equal(grant.Created.CreatedAt) || actual.Privileged ||
		actual.PublishAllPorts ||
		actual.RestartName != "no" ||
		len(actual.Bindings) != 0 ||
		!matchesPostgresRestoreContainer(
			actual.dormantPostgresContainer,
			spec,
			candidate.ContainerID,
			candidate.ConfigSHA256,
		) ||
		actual.State.StartedAt.Before(grant.AdmittedAt) ||
		!actual.State.StartedAt.Before(grant.ExpiresAt) ||
		actual.State.StartedAt.After(time.Now()) {
		return zero, invalidReplicationProbe()
	}
	if spec.service.GetHasHealthcheck() && (actual.State.Health == nil || actual.State.Health.Status != "healthy") {
		return zero, invalidReplicationProbe()
	}
	if err := verifyPostgresRestoreAttachments(ctx, commands, spec, candidate.ContainerID); err != nil {
		return zero, err
	}
	if managed != nil {
		started, err := actual.evidence(spec, candidate, *managed, grant.AdmittedAt, grant.ExpiresAt, time.Now())
		if err != nil || started.EndpointID == serving.EndpointID {
			return zero, invalidReplicationProbe()
		}
		return started, nil
	}
	endpoints := make(map[string]*postgresRestoreEndpoint, len(actual.Networks))
	for name, endpoint := range actual.Networks {
		if endpoint == nil {
			return zero, invalidReplicationProbe()
		}
		endpoints[name] = &postgresRestoreEndpoint{dormantPostgresEndpoint: endpoint.dormantPostgresEndpoint,
			NetworkID: endpoint.NetworkID, Aliases: endpoint.Aliases}
	}
	if actual.Network != spec.network || actual.RestartCount != 0 || !validOwnedNetworkID(actual.SandboxID) ||
		actual.SandboxKey == "" {
		return zero, invalidReplicationProbe()
	}
	runtime := postgresRestoreRuntime{dormantPostgresContainer: actual.dormantPostgresContainer, Networks: endpoints,
		SelectedNetwork: serving.NetworkID, RestartCount: actual.RestartCount}
	started, err := runtime.started(spec, candidate)
	if err != nil || started.EndpointID == serving.EndpointID {
		return zero, invalidReplicationProbe()
	}
	return started, nil
}

func inspectPostgresReplicationRestartPolicy(ctx context.Context, commands runner.Runner, id string,
	policy backingchange.RestartPolicy,
) (managedPostgresStartedContainer, error) {
	var zero managedPostgresStartedContainer
	if policy != (backingchange.RestartPolicy{Name: "no"}) &&
		policy != (backingchange.RestartPolicy{Name: "unless-stopped"}) {
		return zero, invalidReplicationProbe()
	}
	format := strings.TrimSuffix(dormantManagedContainerFormat, "}") +
		`,"MaximumRetryCount":{{json .HostConfig.RestartPolicy.MaximumRetryCount}}}`
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, id}})
	if err != nil {
		return zero, err
	}
	defer clear(result.Stdout)
	var observed struct {
		managedPostgresStartedContainer
		MaximumRetryCount *int
	}
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.MaximumRetryCount == nil ||
		observed.RestartName != policy.Name || *observed.MaximumRetryCount != policy.MaximumRetryCount {
		return zero, invalidReplicationProbe()
	}
	// Match the exact policy above, then reuse the existing Start identity
	// checks, which also expect the initial policy value.
	observed.RestartName = "no"
	return observed.managedPostgresStartedContainer, nil
}

func verifyPostgresReplicationPrimary(
	ctx context.Context,
	commands runner.Runner,
	id string,
	floor postgres16protocol.ReplicationIdentity,
	read func(context.Context) (StartedPostgresRestore, error),
) (StartedPostgresRestore, postgres16protocol.ReplicationIdentity, error) {
	var zero StartedPostgresRestore
	var noIdentity postgres16protocol.ReplicationIdentity
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return zero, noIdentity, ctx.Err()
		case <-timer.C:
		}
		started, err := read(ctx)
		if err != nil {
			timer.Reset(200 * time.Millisecond)
			continue
		}
		fields, err := replicationFields(ctx, query, id, replicationPrimary, 3)
		if err != nil {
			timer.Reset(200 * time.Millisecond)
			continue
		}
		if _, err := postgres16protocol.ParseServerVersion(fields[0]); err != nil || fields[1] != "f" {
			return zero, noIdentity, invalidReplicationProbe()
		}
		identity, err := replicationIdentity(ctx, query, id)
		if err != nil || !meetsPostgresReplicationFloor(identity, floor) {
			return zero, noIdentity, invalidReplicationProbe()
		}
		return started, identity, nil
	}
}
