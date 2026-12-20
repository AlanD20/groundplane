package composehelper

import (
	"context"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresConsumedEnableInspectionInput struct {
	Plan         backingchange.Plan
	RuntimeInput []byte
	VolumeRoot   string
	HostID       string
	PriorRuntime []byte
	Candidate    executionplan.DormantBackingCandidate
	Original     executionplan.PostgresOriginalRecoveryFence
}

// ObservePostgresConsumedEnable reads both exact PostgreSQL generations. It
// cannot start a container or admit retirement. A missing candidate or
// predecessor is not evidence that the enable effect was missed.
func ObservePostgresConsumedEnable(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresConsumedEnableInspectionInput,
) (_ executionplan.InterruptedPostgresOriginalRecoveryObservation, resultErr error) {
	var zero executionplan.InterruptedPostgresOriginalRecoveryObservation
	if ctx == nil || taskRunner == nil {
		return zero, invalidPostgresConsumedEnable()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidPostgresConsumedEnable()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	prior, err := executionplan.OpenBackingInstancePredecessor(
		input.PriorRuntime,
		input.Plan,
		input.HostID,
		input.VolumeRoot,
	)
	if err != nil {
		return zero, err
	}
	dormant, spec, err := openPostgresConsumedEnable(input, prior)
	if err != nil {
		return zero, err
	}
	engine, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	taskRunner = postgresRollbackAgentRunner{Runner: taskRunner}
	checkPrior := postgresConsumedEnablePriorCheck(engine, input.VolumeRoot, prior.Target, input.Original)
	if err := checkPrior(ctx); err != nil {
		return zero, err
	}
	candidate := input.Candidate
	policy, err := inspectPostgresConsumedEnableCandidate(ctx, taskRunner, spec, candidate, dormant.Adopted)
	if err != nil {
		return zero, err
	}
	if err := checkPrior(ctx); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return executionplan.InterruptedPostgresOriginalRecoveryObservation{
		Original: input.Original, Candidate: candidate, CandidateNeverStarted: true,
		CandidateRestartPolicy: policy, CandidateEndpointAbsent: true, ObservedAt: time.Now().UTC(),
	}, nil
}

func openPostgresConsumedEnable(input PostgresConsumedEnableInspectionInput, prior backingchange.DirectPredecessor,
) (DormantPostgresRestoreInput, dormantPostgresSpec, error) {
	candidate := input.Candidate
	exact := input.Original
	target := prior.Target
	candidateData := backingchange.PostgresStorageIdentity{Device: candidate.DataDevice, Inode: candidate.DataInode}
	if _, err := candidate.Generation(); err != nil {
		return DormantPostgresRestoreInput{}, dormantPostgresSpec{}, err
	}
	if target.Engine != backingchange.Postgres || target.ContainerID != exact.ContainerID ||
		!target.StartedAt.Equal(exact.StartedAt) ||
		!exact.FinishedAt.After(exact.StartedAt) ||
		!exact.Data.Valid() ||
		candidateData == exact.Data ||
		candidate.ContainerID == target.ContainerID ||
		candidate.DataVolumeID == target.DataVolumeID {
		return DormantPostgresRestoreInput{}, dormantPostgresSpec{}, invalidPostgresConsumedEnable()
	}
	dormant := DormantPostgresRestoreInput{
		Plan:         input.Plan,
		RuntimeInput: input.RuntimeInput,
		VolumeRoot:   input.VolumeRoot,
		Adopted: pginstancebackup.RestoreCandidateTransfer{
			VolumeID:     candidate.DataVolumeID,
			DockerVolume: candidate.DataDockerName,
			DataDevice:   candidate.DataDevice,
			DataInode:    candidate.DataInode,
		},
	}
	spec, err := openDormantPostgresSpec(dormant)
	if err != nil {
		return DormantPostgresRestoreInput{}, dormantPostgresSpec{}, err
	}
	priorNetwork, err := networkname.New(prior.ConsumerNetworkID)
	if err != nil || spec.network != priorNetwork || candidate.Input != input.Plan.CandidateInput ||
		candidate.ArtifactID != spec.artifact.ArtifactId || candidate.LocalImageID != spec.image ||
		prior.AuthorizedVolumeDirectory != spec.artifact.AuthorizedVolumeDir || target.DataVolumeKey == spec.data.ComposeName {
		return DormantPostgresRestoreInput{}, dormantPostgresSpec{}, invalidPostgresConsumedEnable()
	}
	return dormant, spec, nil
}

func postgresConsumedEnablePriorCheck(engine *backingfence.Executor, root string, target backingchange.FenceTarget,
	exact executionplan.PostgresOriginalRecoveryFence,
) func(context.Context) error {
	return func(ctx context.Context) error {
		observed, err := engine.Inspect(ctx, target)
		if err != nil {
			return err
		}
		data, err := InspectPostgresRetainedData(ctx, root, target)
		if err != nil {
			return err
		}
		if !matchesPostgresConsumedEnableFence(exact, observed, backingchange.PostgresStorageIdentity(data)) {
			return invalidPostgresConsumedEnable()
		}
		return nil
	}
}

func inspectPostgresConsumedEnableCandidate(ctx context.Context, taskRunner runner.Runner, spec dormantPostgresSpec,
	candidate executionplan.DormantBackingCandidate, adopted pginstancebackup.RestoreCandidateTransfer,
) (string, error) {
	dir := spec.artifact.AuthorizedVolumeDir
	key := spec.data.ComposeName
	if err := verifyDormantPostgresInode(dir, key, adopted); err != nil {
		return "", err
	}
	ids, err := listDormantPostgresContainers(ctx, taskRunner, spec)
	if err != nil {
		return "", err
	}
	if len(ids) != 1 || ids[0] != candidate.ContainerID {
		return "", invalidPostgresConsumedEnable()
	}
	// The native dormant receipt already committed the Compose configuration
	// hash. Verify the live label without rerendering Compose or reading entries.
	if err := verifyDormantPostgresContainer(ctx, taskRunner, spec, candidate.ContainerID, candidate.ConfigSHA256); err != nil {
		return "", err
	}
	if err := inspectPostgresConsumedEnableNetwork(ctx, taskRunner, spec, candidate.ContainerID); err != nil {
		return "", err
	}
	policy, err := inspectPostgresConsumedEnablePolicy(ctx, taskRunner, candidate.ContainerID)
	if err != nil {
		return "", err
	}
	if err := verifyDormantPostgresInode(dir, key, adopted); err != nil {
		return "", err
	}
	return policy, nil
}

func matchesPostgresConsumedEnableFence(
	exact executionplan.PostgresOriginalRecoveryFence,
	observed backingfence.Observation,
	data backingchange.PostgresStorageIdentity,
) bool {
	return observed.ContainerID == exact.ContainerID && observed.Status == backingfence.Exited &&
		observed.RestartDisabled && observed.ExitCode == 0 && observed.StartedAt.Equal(exact.StartedAt) &&
		observed.FinishedAt.Equal(exact.FinishedAt) && data == exact.Data
}

func inspectPostgresConsumedEnableNetwork(
	ctx context.Context,
	taskRunner runner.Runner,
	spec dormantPostgresSpec,
	id string,
) error {
	networkID, err := inspectPostgresRestoreNetwork(ctx, taskRunner, spec)
	if err != nil {
		return err
	}
	const format = `{"Id":{{json .Id}},"Containers":{{json .Containers}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", format, networkID}})
	if err != nil {
		return postgresRestoreCommandError(err, "Docker could not inspect the reviewed PostgreSQL network membership")
	}
	defer clear(result.Stdout)
	var observed struct {
		ID         string
		Containers map[string]json.RawMessage
	}
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.ID != networkID || observed.Containers == nil {
		return invalidPostgresConsumedEnable()
	}
	for member := range observed.Containers {
		if !validComponentContainerID(member) || member == id {
			return invalidPostgresConsumedEnable()
		}
	}
	return nil
}

func inspectPostgresConsumedEnablePolicy(ctx context.Context, taskRunner runner.Runner, id string) (string, error) {
	const format = `{"Id":{{json .Id}},"State":{{json .State}},"RestartCount":{{json .RestartCount}},"Policy":{{json .HostConfig.RestartPolicy}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, id}})
	if err != nil {
		return "", postgresRestoreCommandError(err, "Docker could not inspect the dormant PostgreSQL restart policy")
	}
	defer clear(result.Stdout)
	var observed struct {
		ID    string
		State *struct {
			dormantPostgresState
			StartedAt  *time.Time
			FinishedAt *time.Time
		}
		RestartCount *uint64
		Policy       struct {
			Name              string
			MaximumRetryCount *uint64
		}
	}
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.ID != id || observed.State == nil ||
		observed.State.StartedAt == nil || !observed.State.StartedAt.IsZero() ||
		observed.State.FinishedAt == nil || !observed.State.FinishedAt.IsZero() ||
		!neverStartedPostgres(&observed.State.dormantPostgresState) ||
		observed.RestartCount == nil || *observed.RestartCount != 0 ||
		observed.Policy.MaximumRetryCount == nil || *observed.Policy.MaximumRetryCount != 0 ||
		observed.Policy.Name != "no" && observed.Policy.Name != "unless-stopped" {
		return "", invalidPostgresConsumedEnable()
	}
	return observed.Policy.Name, nil
}

func invalidPostgresConsumedEnable() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL consumed enable inspection requires two exact retained generations and an unattached never-started candidate",
	)
}
