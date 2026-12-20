package composehelper

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
)

type managedPreverificationPlacement struct {
	container    string
	data, socket managedProvisionCleanupVolumeObservation
	directory    bool
}

func checkManagedPostgresPreverificationPlacement(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresPreverificationInput,
) (bool, error) {
	state, err := inspectManagedPostgresPreverificationPlacement(ctx, commands, input)
	return state.directory, err
}

func inspectManagedPostgresPreverificationPlacement(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresPreverificationInput,
) (managedPreverificationPlacement, error) {
	var zero managedPreverificationPlacement
	_, path, inode, err := openManagedPostgresPreverificationStorage(ctx, commands, input)
	if err != nil {
		return zero, err
	}
	old := input.Forward
	if input.PlacementRevision <= 0 || input.PlacementAdmittedAt.Location() != time.UTC ||
		input.PlacementAdmittedAt.Before(*old.StartedAt) || !input.PlacementAdmittedAt.Before(old.Deadline) ||
		input.PlacementAdmittedAt.After(time.Now()) {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	spec, err := managedPostgresPreverificationSpec(input)
	if err != nil {
		return zero, err
	}
	prior, err := executionplan.OpenManagedPostgresRestorePrior(
		input.PriorRuntime,
		input.PriorAbsence,
		input.Plan,
		input.Authority,
		spec.artifact.GetAuthorizedVolumeDir(),
	)
	if err != nil {
		return zero, err
	}
	original := prior.Topology
	if candidate := input.Dormant; candidate != nil {
		runtime, err := executionplan.OpenBackingInstanceRuntime(input.RuntimeInput, input.Plan)
		if err != nil || prior.Absence == nil || candidate.ContainerID == original.Primary.ContainerID ||
			candidate.ContainerID == original.Proxy.ContainerID {
			return zero, invalidManagedPostgresDormantCleanup()
		}
		if _, err := executionplan.ValidateDormantPostgresCandidate(*candidate, input.Plan, runtime,
			executionplan.PostgresRecoveryObservation{PayloadDevice: input.Adopted.DataDevice, DataInode: input.Adopted.DataInode},
		); err != nil {
			return zero, err
		}
	}
	commands = postgresRollbackAgentRunner{Runner: commands}
	if prior.Absence == nil {
		priorSocket, err := readPostgresRuntimeSocketMount(ctx, commands, original.Primary, "")
		if err != nil || spec.socket.DockerName() == priorSocket.DockerName() {
			return zero, invalidManagedPostgresDormantCleanup()
		}
	} else {
		priorSocket := postgres16protocol.SocketVolume{EnvironmentID: original.Primary.EnvironmentID, ServiceID: original.Primary.ServiceID}
		if spec.socket.DockerName() == priorSocket.DockerName() {
			return zero, invalidManagedPostgresDormantCleanup()
		}
		priorSocket.DataVolumeID = original.Primary.DataVolumeID
		if spec.socket.DockerName() == priorSocket.DockerName() {
			return zero, invalidManagedPostgresDormantCleanup()
		}
	}
	observed, err := inspectManagedPreverificationObjects(ctx, commands, input, spec, path.VolumeDir)
	if err != nil {
		return zero, err
	}
	observed.directory, err = (environmentdirectoryhelper.Creator{}).InspectAdoptedManagedVolume(ctx, path, inode)
	if err != nil {
		return zero, err
	}
	if !observed.directory &&
		(observed.container != "" || observed.data.CreatedAt != "" || observed.socket.CreatedAt != "") {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	observer, err := localPostgresRollbackObserver(input.Replacement.AgentID, input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	inventory, err := postgresDormantRetirementDockerStateWithSocket(ctx, commands, spec,
		observed.container, observed.socket.Mountpoint, observer)
	if err != nil {
		return zero, err
	}
	if inventory.Container != (observed.container != "") || inventory.Volume != (observed.data.CreatedAt != "") {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	var verify func(context.Context) error
	if observed.container != "" {
		if err := VerifyManagedPostgresRestoreConfiguration(input.Plan, input.Authority, input.AuthorityInput,
			input.Forward.Executor.HostID, input.VolumeRoot, input.RuntimeInput); err != nil {
			return zero, err
		}
		hash, hashErr := dormantPostgresConfigHash(ctx, commands, spec)
		if hashErr != nil {
			return zero, hashErr
		}
		if input.Dormant != nil && hash != input.Dormant.ConfigSHA256 {
			return zero, invalidManagedPostgresDormantCleanup()
		}
		verify = func(ctx context.Context) error {
			return inspectManagedRestoreDormantContainerCreatedWithin(ctx, commands, spec, observed.container, hash,
				input.Authority, input.PlacementAdmittedAt, old.Deadline)
		}
	}
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return zero, err
	}
	if prior.Absence != nil {
		engine, openErr := backingfence.New(input.VolumeRoot)
		if openErr != nil {
			return zero, errors.Join(openErr, proxy.Close())
		}
		err = engine.VerifyMissingManagedPostgresCleanup(
			ctx,
			proxy,
			*prior.Absence,
			input.Plan.CandidateVolume,
			observed.container,
			verify,
		)
		err = errors.Join(err, engine.Close())
	} else {
		original.ObservedAt = time.Time{}
		var route []byte
		if observed.container == "" {
			route, err = proxy.ObserveInstalledPostgresTopology(ctx, original)
		} else {
			route, err = proxy.ObservePostgresDormantCandidateTopology(ctx, original, observed.container, verify)
		}
		clear(route)
	}
	if err := errors.Join(err, proxy.Close()); err != nil {
		return zero, err
	}
	return observed, ctx.Err()
}

func inspectManagedPreverificationObjects(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresPreverificationInput,
	spec dormantPostgresSpec,
	volumeDir string,
) (managedPreverificationPlacement, error) {
	var result managedPreverificationPlacement
	containers, err := listDormantPostgresContainers(ctx, commands, spec)
	if err != nil {
		return result, err
	}
	if len(containers) != 0 {
		result.container = containers[0]
		if input.Dormant != nil && result.container != input.Dormant.ContainerID {
			return result, invalidManagedPostgresDormantCleanup()
		}
	}
	dataPath := filepath.Join(volumeDir, spec.data.GetComposeName())
	data, err := inspectManagedCleanupVolume(ctx, commands, managedProvisionCleanupVolume{
		name: spec.data.GetDockerName(), from: input.PlacementAdmittedAt, until: input.Forward.Deadline.Add(-time.Nanosecond),
		matches: func(actual managedVolumeInspection) bool {
			return managedVolumeMatches(actual, spec.data, dataPath, spec.artifact.ProjectName)
		},
	}, result.container)
	if err != nil {
		return result, err
	}
	socket, err := inspectManagedCleanupVolume(ctx, commands, managedProvisionCleanupVolume{
		name: spec.socket.DockerName(), from: input.PlacementAdmittedAt, until: input.Forward.Deadline.Add(-time.Nanosecond),
		matches: func(actual managedVolumeInspection) bool {
			return actual.Driver == "local" && len(actual.Options) == 0 &&
				spec.socket.MatchesDockerLabels(actual.Labels)
		},
	}, result.container)
	if err != nil {
		return result, err
	}
	if data != nil {
		result.data = *data
	}
	if socket != nil {
		result.socket = *socket
	}
	if result.container != "" && (data == nil || socket == nil) {
		return result, invalidManagedPostgresDormantCleanup()
	}
	return result, ctx.Err()
}

func retireManagedPostgresPreverificationPlacement(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresPreverificationInput,
	verifySource func(context.Context) error,
) error {
	spec, err := managedPostgresPreverificationSpec(input)
	if err != nil {
		return err
	}
	inspect := func() (managedPreverificationPlacement, error) {
		if err := verifySource(ctx); err != nil {
			return managedPreverificationPlacement{}, err
		}
		return inspectManagedPostgresPreverificationPlacement(ctx, commands, input)
	}
	state, err := inspect()
	if err != nil {
		return err
	}
	local := postgresRollbackAgentRunner{Runner: commands}
	return retireManagedPreverificationObjects(state, spec.data.GetDockerName(), spec.socket.DockerName(), inspect,
		func(kind, name string) error {
			result, err := runEntryCommand(
				ctx,
				local,
				runner.RunCmdOpts{Name: DockerExecutable, Args: []string{kind, "rm", "--", name}},
			)
			clear(result.Stdout)
			return err
		})
}

func retireManagedPreverificationObjects(state managedPreverificationPlacement, dataName, socketName string,
	inspect func() (managedPreverificationPlacement, error), remove func(kind, name string) error,
) error {
	steps := []struct {
		kind, name string
		changed    bool
		after      managedPreverificationPlacement
	}{
		{kind: "container", name: state.container, changed: state.container != "",
			after: managedPreverificationPlacement{data: state.data, socket: state.socket, directory: state.directory}},
		{kind: "volume", name: dataName, changed: state.data.CreatedAt != "",
			after: managedPreverificationPlacement{socket: state.socket, directory: state.directory}},
		{kind: "volume", name: socketName, changed: state.socket.CreatedAt != "",
			after: managedPreverificationPlacement{directory: state.directory}},
	}
	for _, step := range steps {
		if !step.changed {
			continue
		}
		current, err := inspect()
		if err != nil {
			return err
		}
		if current != state {
			return invalidManagedPostgresDormantCleanup()
		}
		removeErr := remove(step.kind, step.name)
		current, err = inspect()
		if err != nil || current != step.after {
			return errors.Join(invalidManagedPostgresDormantCleanup(), err, removeErr)
		}
		state = current
	}
	return nil
}
