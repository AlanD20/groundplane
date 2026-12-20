package composehelper

import (
	"context"
	"encoding/hex"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type DormantPostgresRetirementInput struct {
	Restore          DormantPostgresRestoreInput
	Forward          workexecution.Attempt
	Replacement      workexecution.Identity
	Verified         backingchange.Receipt
	VerifiedRevision int64
	CleanupRevision  int64
	Dormant          DormantPostgresRestore
	PriorRuntime     []byte
	PriorAbsence     []byte
}

// RetireDormantPostgresRestore leaves the original and shared resources in
// place. The caller owns the current replacement process and has committed
// the cleanup grant excluding any predecessor fence or candidate start.
func RetireDormantPostgresRestore(ctx context.Context, taskRunner runner.Runner, input DormantPostgresRetirementInput,
) (executionplan.DormantPostgresRetirementReadback, error) {
	var zero executionplan.DormantPostgresRetirementReadback
	if ctx == nil || taskRunner == nil {
		return zero, invalidDormantPostgresRetirement()
	}
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
		return zero, invalidDormantPostgresRetirement()
	}
	spec, priorKey, err := openDormantPostgresRetirement(input)
	if err != nil {
		return zero, err
	}
	observer, err := localPostgresRollbackObserver(input.Replacement.AgentID, input.Restore.VolumeRoot)
	if err != nil {
		return zero, err
	}
	dormant := input.Dormant
	identity := environmentdirectoryhelper.AdoptedManagedVolumeIdentity{
		Device: dormant.DataDevice, Inode: dormant.DataInode, PriorComposeKey: priorKey,
	}
	at, err := ids.Timestamp(ids.KindAttempt, input.Forward.ID)
	if err != nil {
		return zero, err
	}
	intent, err := hex.DecodeString(input.Forward.Input.SHA256)
	if err != nil {
		return zero, err
	}
	path := environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest{TaskID: input.Forward.TaskID,
		OperationID:  ids.DeriveAt(ids.KindOperation, at, input.Forward.ID, "retire-postgres-dormant"),
		IntentSHA256: intent, VolumeRoot: input.Restore.VolumeRoot, VolumeDir: spec.artifact.AuthorizedVolumeDir,
		VolumeID: dormant.DataVolumeID, ComposeKey: spec.data.GetComposeName()}
	if err := retireDormantPostgresArtifacts(ctx, taskRunner, input.Restore, spec, observer, dormant, path, identity,
		func(ctx context.Context) error { return ctx.Err() }); err != nil {
		return zero, err
	}
	return executionplan.DormantPostgresRetirementReadback{
		ForwardAttemptID: input.Forward.ID,
		VerifiedRevision: input.VerifiedRevision,
		CleanupRevision:  input.CleanupRevision,
		ContainerID:      dormant.ContainerID,
		VolumeID:         dormant.DataVolumeID,
		DockerName:       dormant.DataDockerName,
		Device:           dormant.DataDevice,
		Inode:            dormant.DataInode,
		ObservedAt:       time.Now().UTC(),
	}, nil
}

func retireDormantPostgresArtifacts(
	ctx context.Context,
	taskRunner runner.Runner,
	input DormantPostgresRestoreInput,
	spec dormantPostgresSpec,
	observer postgresRollbackObserver,
	dormant DormantPostgresRestore,
	path environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest,
	identity environmentdirectoryhelper.AdoptedManagedVolumeIdentity,
	check func(context.Context) error,
) error {
	commands := postgresRollbackAgentRunner{Runner: taskRunner}
	verify := func(ctx context.Context) error {
		actual, err := ObserveDormantPostgresRestore(ctx, commands, input, dormant.ContainerID)
		if err != nil {
			return err
		}
		if actual != dormant {
			return invalidDormantPostgresRetirement()
		}
		return nil
	}
	return retireDormantPostgresArtifactsWithVerifier(
		ctx,
		commands,
		spec,
		observer,
		dormant,
		path,
		identity,
		check,
		verify,
	)
}

func retireDormantPostgresArtifactsWithVerifier(
	ctx context.Context,
	commands runner.Runner,
	spec dormantPostgresSpec,
	observer postgresRollbackObserver,
	dormant DormantPostgresRestore,
	path environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest,
	identity environmentdirectoryhelper.AdoptedManagedVolumeIdentity,
	check, verify func(context.Context) error,
) error {
	files := environmentdirectoryhelper.Creator{}
	inspect := func(ctx context.Context) (dormantPostgresRetirementState, error) {
		if err := check(ctx); err != nil {
			return dormantPostgresRetirementState{}, err
		}
		state, err := postgresDormantRetirementDockerState(ctx, commands, spec, dormant.ContainerID, observer)
		if err != nil {
			return state, err
		}
		state.Directory, err = files.InspectAdoptedManagedVolume(ctx, path, identity)
		return state, err
	}
	effects := dormantPostgresRetirementEffects{
		inspect: inspect,
		verify:  verify,
		removeContainer: func(ctx context.Context) error {
			if err := check(ctx); err != nil {
				return err
			}
			result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
				Args: []string{"container", "rm", dormant.ContainerID}})
			clear(result.Stdout)
			return err
		},
		removeVolume: func(ctx context.Context) error {
			if err := check(ctx); err != nil {
				return err
			}
			result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
				Args: []string{"volume", "rm", dormant.DataDockerName}})
			clear(result.Stdout)
			return err
		},
		removeDirectory: func(ctx context.Context) (bool, error) {
			if err := check(ctx); err != nil {
				return false, err
			}
			batch, err := files.RemoveAdoptedManagedVolume(ctx, path, identity)
			if err == nil {
				path.Cursor = slices.Clone(batch.NextCursor)
			}
			return batch.Complete, err
		},
	}
	return retireDormantPostgresRestore(ctx, effects)
}

func openDormantPostgresRetirement(input DormantPostgresRetirementInput) (dormantPostgresSpec, string, error) {
	var zero dormantPostgresSpec
	old, current, plan := input.Forward, input.Replacement, input.Restore.Plan
	dormant := input.Dormant
	if old.Validate() != nil || old.Executor.Executor != workexecution.Agent ||
		old.Direction != workexecution.Forward ||
		old.StartedAt == nil ||
		old.FinishedAt != nil ||
		current.Validate() != nil ||
		current.Executor != workexecution.Agent ||
		old.Executor.HostID != current.HostID ||
		old.Executor.Generation >= current.Generation ||
		input.VerifiedRevision <= 0 ||
		input.CleanupRevision <= input.VerifiedRevision ||
		input.Verified.Effect.Step != backingchange.VerifyCandidate ||
		dormant.Input != plan.CandidateInput {
		return zero, "", invalidDormantPostgresRetirement()
	}
	progress, err := (backingchange.Cutover{Plan: old.Input}).Begin(plan)
	if err != nil {
		return zero, "", err
	}
	if _, err := progress.Acknowledge(plan, input.Verified); err != nil {
		return zero, "", err
	}
	generation, err := dormant.Generation()
	if err != nil || input.Verified.Observed != generation || input.Verified.Proof != generation.Runtime ||
		input.Restore.Adopted.DataInode != dormant.DataInode || input.Restore.Adopted.DataDevice != dormant.DataDevice {
		return zero, "", invalidDormantPostgresRetirement()
	}
	spec, err := openDormantPostgresSpec(input.Restore)
	if err != nil {
		return zero, "", err
	}
	if dormant.ArtifactID != spec.artifact.GetArtifactId() || dormant.LocalImageID != spec.image ||
		dormant.DataVolumeID != spec.data.GetVolumeId() || dormant.DataDockerName != spec.data.GetDockerName() {
		return zero, "", invalidDormantPostgresRetirement()
	}
	priorKey, err := dormantPostgresRetirementPrior(input, spec)
	if err != nil || priorKey == spec.data.GetComposeName() {
		return zero, "", invalidDormantPostgresRetirement()
	}
	return spec, priorKey, nil
}

func dormantPostgresRetirementPrior(input DormantPostgresRetirementInput, spec dormantPostgresSpec) (string, error) {
	plan, host, root := input.Restore.Plan, input.Forward.Executor.HostID, input.Restore.VolumeRoot
	if plan.PriorRuntime != nil {
		prior, err := executionplan.OpenBackingInstancePredecessor(input.PriorRuntime, plan, host, root)
		if err != nil || len(input.PriorAbsence) != 0 || prior.Target.Engine != backingchange.Postgres ||
			prior.Target.ContainerID == input.Dormant.ContainerID || prior.AuthorizedVolumeDirectory != spec.artifact.AuthorizedVolumeDir {
			return "", invalidDormantPostgresRetirement()
		}
		return prior.Target.DataVolumeKey, nil
	}
	prior, err := executionplan.OpenBackingInstanceAbsence(input.PriorAbsence, plan, host, root)
	if err != nil || len(input.PriorRuntime) != 0 ||
		prior.AuthorizedVolumeDirectory != spec.artifact.AuthorizedVolumeDir ||
		prior.PriorRuntime != nil && prior.PriorRuntime.ContainerID == input.Dormant.ContainerID {
		return "", invalidDormantPostgresRetirement()
	}
	if prior.RetainedVolume != nil {
		return prior.RetainedVolume.Key, nil
	}
	return "", nil
}

func invalidDormantPostgresRetirement() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted PostgreSQL restore cleanup requires its exact never-started candidate and adopted storage",
	)
}
