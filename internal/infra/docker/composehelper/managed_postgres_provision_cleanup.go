package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// CleanupManagedPostgresProvisionRuntime removes the owned Docker objects and
// retains any data directory the failed primary may have initialized. The
// recovery attempt holds the original claims until the Controller settles it.
func CleanupManagedPostgresProvisionRuntime(
	ctx context.Context,
	commands runner.Runner,
	volumeRoot string,
	attempt workexecution.Attempt,
	identity workexecution.Identity,
	wire []byte,
	recovery backingprovision.ManagedPostgresRecovery,
) error {
	plan, reference, err := backingprovision.DecodeManagedPostgresProvision(wire)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	if ctx == nil || commands == nil || attempt.Executor != identity || attempt.StartedAt == nil ||
		now.Before(*attempt.StartedAt) || !now.Before(attempt.Deadline) || plan.VolumeRoot != volumeRoot ||
		reference != attempt.Input || plan.Placement.HostID != identity.HostID || recovery.ValidateFor(attempt, plan) != nil {
		return invalidManagedPostgresProvisionCleanup()
	}
	spec, err := openManagedPostgresDormantSpec(plan)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	local := postgresRollbackAgentRunner{Runner: commands}
	boundary := recovery.Boundary
	upper := *recovery.Forward.FinishedAt
	if recovery.Forward.Deadline.Before(upper) {
		upper = recovery.Forward.Deadline
	}
	targets := []managedProvisionCleanupTarget{
		managedProvisionCleanupAuthority(
			spec.proxy,
			boundary,
			backingprovision.ManagedProxyCreate,
			backingprovision.ManagedStartProxy,
			upper,
		),
		managedProvisionCleanupAuthority(
			spec.primary,
			boundary,
			backingprovision.ManagedPrimaryCreate,
			backingprovision.ManagedStartPrimary,
			upper,
		),
	}
	consumer, _ := boundary.Receipt(backingprovision.ManagedConsumerBridge)
	upstream, _ := boundary.Receipt(backingprovision.ManagedUpstreamBridge)
	networks := map[string]string{
		spec.consumer.Name: consumer.Observation.Object,
		spec.upstream.Name: upstream.Observation.Object,
	}
	dormant, hasHashes := boundary.Receipt(backingprovision.ManagedVerifyDormant)
	directories, _ := boundary.Receipt(backingprovision.ManagedPrepareDirectories)
	read := func(ctx context.Context, target managedProvisionCleanupTarget) (managedProvisionContainer, error) {
		var zero managedProvisionContainer
		ids, err := listDormantDatabaseContainers(ctx, local, spec.artifact.ProjectName, target.service.ComposeName)
		if err != nil {
			return zero, err
		}
		if len(ids) == 0 {
			return zero, requireManagedProvisionContainerAbsent(ctx, local, target.id)
		}
		if target.createFrom.IsZero() || target.id != "" && ids[0] != target.id {
			return zero, invalidManagedPostgresProvisionCleanup()
		}
		var hash [sha256.Size]byte
		if hasHashes {
			encoded := dormant.Observation.ProxyHash
			if target.service == spec.primary {
				encoded = dormant.Observation.PrimaryHash
			}
			if _, err := hex.Decode(hash[:], []byte(encoded)); err != nil {
				return zero, invalidManagedPostgresProvisionCleanup()
			}
		} else {
			// A pending create can have left a dormant container before the
			// combined receipt captured the Compose hashes. Reopen its exact
			// materialized configuration and empty, original storage.
			if err := verifyManagedProvisionStorage(spec, directories.Observation.Storage, true); err != nil {
				return zero, err
			}
			hash, err = dormantDatabaseConfigHash(ctx, local, spec.artifact, target.service.ComposeName)
			if err != nil {
				return zero, err
			}
		}
		actual, err := inspectManagedProvisionContainer(ctx, local, spec, target.service, hash, target.createFrom)
		if err != nil {
			return zero, err
		}
		if actual.ID != ids[0] || !target.matches(actual, spec, networks) {
			return zero, invalidManagedPostgresProvisionCleanup()
		}
		return actual, nil
	}
	if err := cleanupManagedProvisionRuntimes(ctx, local, targets, read, func(ctx context.Context) error {
		return inspectManagedPostgresDormantProject(ctx, local, spec)
	}); err != nil {
		return err
	}
	if err := cleanupManagedProvisionNetworks(ctx, local, spec, recovery, upper); err != nil {
		return err
	}
	if err := cleanupManagedProvisionVolumes(ctx, local, spec, recovery); err != nil {
		return err
	}
	if !managedProvisionPrimaryMayHaveStarted(recovery.Boundary) {
		return nil
	}
	directory := filepath.Join(spec.artifact.AuthorizedVolumeDir, spec.data.ComposeName)
	if err := verifyManagedProvisionDataDetached(ctx, local, volumeRoot, directory, attempt); err != nil {
		return err
	}
	return retainFailedManagedPostgresData(ctx, spec, recovery)
}

func managedProvisionPrimaryMayHaveStarted(progress backingprovision.ManagedPostgresProgress) bool {
	stage := backingprovision.ManagedStartPrimary
	_, started := progress.Receipt(stage)
	return started || progress.Pending != nil && progress.Pending.Stage == stage
}

type managedProvisionCleanupTarget struct {
	service      *agentpb.ComposeService
	id           string
	createFrom   time.Time
	createUntil  time.Time
	startFrom    time.Time
	startUntil   time.Time
	exactStarted time.Time
}

func managedProvisionCleanupAuthority(
	service *agentpb.ComposeService,
	boundary backingprovision.ManagedPostgresProgress,
	create, start backingprovision.ManagedPostgresStage,
	upper time.Time,
) managedProvisionCleanupTarget {
	target := managedProvisionCleanupTarget{service: service, createUntil: upper, startUntil: upper}
	if receipt, exists := boundary.Receipt(create); exists {
		target.id, target.createFrom = receipt.Observation.Object, receipt.Grant.AdmittedAt
		if receipt.Observation.ObservedAt.Before(target.createUntil) {
			target.createUntil = receipt.Observation.ObservedAt
		}
	}
	if receipt, exists := boundary.Receipt(start); exists {
		target.startFrom, target.exactStarted = receipt.Grant.AdmittedAt, receipt.Observation.StartedAt
		if receipt.Observation.ObservedAt.Before(target.startUntil) {
			target.startUntil = receipt.Observation.ObservedAt
		}
	}
	if pending := boundary.Pending; pending != nil {
		switch pending.Stage {
		case create:
			target.createFrom = pending.AdmittedAt
		case start:
			target.startFrom = pending.AdmittedAt
		}
	}
	return target
}

func (target managedProvisionCleanupTarget) matches(actual managedProvisionContainer, spec managedPostgresDormantSpec,
	networks map[string]string,
) bool {
	if actual.Created.IsZero() || actual.Created.Before(target.createFrom) ||
		actual.Created.After(target.createUntil) ||
		actual.State == nil ||
		target.id != "" && actual.ID != target.id {
		return false
	}
	networksForTarget := []string{spec.upstream.Name}
	if target.service == spec.proxy {
		networksForTarget = append(networksForTarget, spec.consumer.Name)
	}
	for name, endpoint := range actual.Networks {
		if endpoint == nil ||
			endpoint.NetworkID != "" && (networks[name] == "" || endpoint.NetworkID != networks[name]) {
			return false
		}
	}
	if neverStartedPostgres(actual.State) {
		return target.exactStarted.IsZero() &&
			spec.hasInactiveProvisionAttachments(actual, target.service == spec.primary, networks)
	}
	state := actual.State
	if target.startFrom.IsZero() || state.StartedAt.IsZero() || state.StartedAt.Before(actual.Created) ||
		state.StartedAt.Before(target.startFrom) || state.StartedAt.After(target.startUntil) ||
		!target.exactStarted.IsZero() && !state.StartedAt.Equal(target.exactStarted) {
		return false
	}
	if state.Status == "exited" {
		return !state.Running && !state.Paused && !state.Restarting && !state.Dead && state.PID == 0 &&
			spec.hasInactiveProvisionAttachments(actual, target.service == spec.primary, networks) &&
			!state.FinishedAt.Before(state.StartedAt) && !state.FinishedAt.After(time.Now())
	}
	if !runningManagedProvisionProcess(actual, target.startFrom, networksForTarget...) {
		return false
	}
	for _, name := range networksForTarget {
		endpoint := actual.Networks[name]
		if networks[name] == "" || endpoint.NetworkID != networks[name] || !validOwnedNetworkID(endpoint.EndpointID) ||
			endpoint.IPAddress == "" || endpoint.GlobalIPv6Address != "" {
			return false
		}
	}
	if target.service == spec.primary {
		return actual.Network == spec.upstream.Name &&
			actual.Networks[spec.upstream.Name].IPAddress == spec.plan.Route.Upstream.String()
	}
	return (actual.Network == spec.consumer.Name || actual.Network == spec.upstream.Name) &&
		actual.Networks[spec.upstream.Name].IPAddress == spec.plan.ProxyIP.String()
}

func requireManagedProvisionContainerAbsent(ctx context.Context, commands runner.Runner, id string) error {
	if id == "" {
		return nil
	}
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc", "--filter=id=" + id}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	if strings.TrimSpace(string(result.Stdout)) != "" {
		return invalidManagedPostgresProvisionCleanup()
	}
	return nil
}

func cleanupManagedProvisionRuntimes(
	ctx context.Context,
	commands runner.Runner,
	targets []managedProvisionCleanupTarget,
	read func(context.Context, managedProvisionCleanupTarget) (managedProvisionContainer, error),
	census func(context.Context) error,
) error {
	if err := census(ctx); err != nil {
		return err
	}
	// Pin both observed identities before taking the stable listener offline.
	present := make([]bool, len(targets))
	for index, target := range targets {
		observed, err := read(ctx, target)
		if err != nil {
			return err
		}
		if observed.ID != "" {
			targets[index].id = observed.ID
			targets[index].exactStarted = observed.State.StartedAt
			present[index] = true
		}
	}
	for index, target := range targets {
		if !present[index] {
			continue
		}
		if err := cleanupManagedProvisionRuntime(ctx, commands, target, read); err != nil {
			return err
		}
	}
	if err := census(ctx); err != nil {
		return err
	}
	for _, target := range targets {
		current, err := read(ctx, target)
		if err != nil {
			return err
		}
		if current.ID != "" {
			return invalidManagedPostgresProvisionCleanup()
		}
	}
	return ctx.Err()
}

func cleanupManagedProvisionRuntime(ctx context.Context, commands runner.Runner, target managedProvisionCleanupTarget,
	read func(context.Context, managedProvisionCleanupTarget) (managedProvisionContainer, error),
) error {
	current, err := read(ctx, target)
	if err != nil || current.ID == "" {
		return err
	}
	if current.State.Running {
		if err := ctx.Err(); err != nil {
			return err
		}
		result, stopErr := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: []string{"container", "stop", "--time", "30", "--", target.id}})
		clear(result.Stdout)
		current, err = read(ctx, target)
		if err != nil {
			return err
		}
		if current.ID == "" {
			return nil
		}
		if current.State.Status != "exited" {
			return errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresProvisionCleanup(), stopErr)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	result, removeErr := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "rm", "--", target.id}})
	clear(result.Stdout)
	current, err = read(ctx, target)
	if err != nil {
		return err
	}
	if current.ID != "" {
		return errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresProvisionCleanup(), removeErr)
	}
	return nil
}

func invalidManagedPostgresProvisionCleanup() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL cleanup requires the exact failed installation containers and owned recovery attempt",
	)
}
