package composehelper

import (
	"context"
	"net/netip"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func startPostgresRollbackContainer(ctx context.Context, taskRunner runner.Runner, id string) error {
	if !workloadimage.LocalIDValid("sha256:" + id) {
		return invalidPostgresRollbackEnable()
	}
	result, err := taskRunner.Run(ctx, runner.RunCmdOpts{
		Name: DockerExecutable, Args: []string{"container", "start", id}, Dir: "/",
		Env: slices.Clone(fixedEnvironment), ReplaceEnv: true, CaptureLimitBytes: 32 * 1024,
	})
	clear(result.Stdout)
	clear(result.Stderr)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || result.ExitCode != 0 {
		return errs.New(errs.KindRequestFailed, "Docker could not confirm the retained PostgreSQL start")
	}
	return nil
}

func inspectPostgresRollbackOriginalStart(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackEnableInput,
	grant PostgresRollbackEnableGrant,
) (PostgresRollbackOriginalStart, error) {
	return inspectPostgresRollbackOriginalRuntime(ctx, taskRunner, input, grant, false)
}

func inspectPostgresRollbackOriginalRuntime(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackEnableInput,
	grant PostgresRollbackEnableGrant,
	policyRestored bool,
) (_ PostgresRollbackOriginalStart, resultErr error) {
	var zero PostgresRollbackOriginalStart
	prior, err := validateDirectPostgresRollbackInspection(input.Inspection)
	if err != nil {
		return zero, err
	}
	artifact, digest, err := reopenPostgresRollbackAppliedArtifact(input.Inspection, prior, input.OriginalApplied)
	if err != nil {
		return zero, err
	}
	if digest != input.Verified.OriginalArtifactSHA256 || prior.Target.ImageID != input.Verified.OriginalImageID ||
		!isRecordedPostgresRollbackOriginal(input.Verified.Original, prior.Target, input.Inspection.Original) {
		return zero, invalidPostgresRollbackEnable()
	}
	restore := input.Inspection.Restore
	observer, err := localPostgresRollbackObserver(input.AgentID, restore.VolumeRoot)
	if err != nil {
		return zero, err
	}
	taskRunner = postgresRollbackAgentRunner{Runner: taskRunner}
	candidate, accepted, err := openStoppedPostgresRollbackCandidate(input.Inspection, prior)
	if err != nil {
		return zero, err
	}
	engine, err := backingfence.New(restore.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	inspectOriginal := engine.InspectPostgresRollbackStartedOriginal
	if policyRestored {
		inspectOriginal = engine.InspectPostgresRollbackRestoredRestartPolicy
	}
	verify := func(ctx context.Context) (backingfence.PostgresRollbackStartedOriginal, error) {
		if err := engine.RequirePostgresRollbackMembers(ctx, prior.Target, candidate); err != nil {
			return backingfence.PostgresRollbackStartedOriginal{}, err
		}
		current, err := engine.InspectPostgresRollbackCandidate(ctx, candidate, accepted, prior.ConsumerNetworkID, true)
		if err != nil {
			return backingfence.PostgresRollbackStartedOriginal{}, err
		}
		if !samePostgresRollbackObservation(current, input.Verified.Candidate) {
			return backingfence.PostgresRollbackStartedOriginal{}, invalidPostgresRollbackEnable()
		}
		if err := verifyPostgresRollbackStorage(ctx, input, prior.Target, candidate); err != nil {
			return backingfence.PostgresRollbackStartedOriginal{}, err
		}
		return inspectOriginal(
			ctx,
			prior.Target,
			prior.ConsumerNetworkID,
			accepted.NetworkID,
			grant.AdmittedAt,
			input.Inspection.Original.StoppedAt,
		)
	}
	first, err := verify(ctx)
	if err != nil {
		return zero, err
	}
	image, err := readPostgresRollbackOriginalImage(ctx, taskRunner, prior.Target, artifact)
	if err != nil {
		return zero, err
	}
	if err := readPostgresRollbackClosedTopology(ctx, taskRunner, input.Inspection, prior, observer, &first); err != nil {
		return zero, err
	}
	last, err := verify(ctx)
	if err != nil {
		return zero, err
	}
	observedAt := time.Now().UTC()
	deadline, _ := ctx.Deadline()
	if image != input.Verified.OriginalImageID || first != last ||
		!last.StartedAt.After(input.Verified.Original.FinishedAt) || observedAt.Before(last.StartedAt) ||
		!observedAt.Before(deadline) {
		return zero, invalidPostgresRollbackEnable()
	}
	output := input.Verified
	output.Original = last.Observation
	return PostgresRollbackOriginalStart{
		PostgresRollbackOriginalReadback: output,
		Runtime:                          last,
		GrantRevision:                    grant.Revision,
		ObservedAt:                       observedAt,
	}, nil
}

func openStoppedPostgresRollbackCandidate(
	input PostgresRollbackInspectionInput,
	prior backingchange.DirectPredecessor,
) (
	backingchange.FenceTarget, backingfence.DirectStartedCandidate, error,
) {
	var zero backingfence.DirectStartedCandidate
	spec, err := openPostgresRollbackCandidateSpec(input)
	if err != nil {
		return backingchange.FenceTarget{}, zero, err
	}
	started := input.Serving.Observation.Candidate
	target, err := servingPostgresRollbackTarget(input, spec, started)
	if err != nil {
		return backingchange.FenceTarget{}, zero, err
	}
	address, err := netip.ParseAddr(started.Address)
	if err != nil || started.Network != spec.network || !matchesPostgresLifecycleZone(spec, prior.ConsumerNetworkID) ||
		started.Prepared.ArtifactID != spec.artifact.ArtifactId || started.Prepared.LocalImageID != spec.image ||
		started.Prepared.DataVolumeID != input.Restore.Adopted.VolumeID || started.Prepared.DataDockerName != input.Restore.Adopted.DockerVolume ||
		started.Prepared.DataDevice != input.Restore.Adopted.DataDevice || started.Prepared.DataInode != input.Restore.Adopted.DataInode {
		return backingchange.FenceTarget{}, zero, invalidPostgresRollbackEnable()
	}
	return target, backingfence.DirectStartedCandidate{StartedAt: started.StartedAt, NetworkID: started.NetworkID,
		EndpointID: started.EndpointID, Address: address, DormantCandidate: backingfence.DormantCandidate{
			ContainerID: target.ContainerID, ImageID: target.ImageID, ComposeName: target.ComposeName,
			AppliedPlanID: target.AppliedPlanID, RenderGeneration: target.RenderGeneration, ConfigSHA256: started.Prepared.ConfigSHA256,
			Volume: backingfence.AbsenceVolume{ID: target.DataVolumeID, Key: target.DataVolumeKey},
		}}, nil
}

func verifyPostgresRollbackStorage(
	ctx context.Context,
	input PostgresRollbackEnableInput,
	original, candidate backingchange.FenceTarget,
) error {
	oldData, err := InspectPostgresRetainedData(ctx, input.Inspection.Restore.VolumeRoot, original)
	if err != nil {
		return err
	}
	newData, err := InspectPostgresRetainedData(ctx, input.Inspection.Restore.VolumeRoot, candidate)
	if err != nil {
		return err
	}
	started := input.Inspection.Serving.Observation.Candidate.Prepared
	if oldData != input.Inspection.Original.Data || newData.Device != started.DataDevice ||
		newData.Inode != started.DataInode ||
		input.Verified.OriginalData != (backingchange.PostgresStorageIdentity{Device: oldData.Device, Inode: oldData.Inode}) ||
		input.Verified.CandidateData != (backingchange.PostgresStorageIdentity{Device: newData.Device, Inode: newData.Inode}) {
		return invalidPostgresRollbackEnable()
	}
	return nil
}

func samePostgresRollbackObservation(first, second backingfence.Observation) bool {
	first.StartedAt, first.FinishedAt = first.StartedAt.UTC(), first.FinishedAt.UTC()
	second.StartedAt, second.FinishedAt = second.StartedAt.UTC(), second.FinishedAt.UTC()
	return first == second
}
