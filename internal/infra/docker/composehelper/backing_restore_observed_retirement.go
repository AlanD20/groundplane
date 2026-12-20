package composehelper

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
)

type ObservedDormantPostgresRetirementInput struct {
	Restore             DormantPostgresRestoreInput
	Forward             workexecution.Attempt
	Replacement         workexecution.Identity
	PriorRuntime        []byte
	Observation         executionplan.InterruptedPostgresAdoptedObservation
	ObservationRevision int64
	CleanupRevision     int64
}

// RetireObservedDormantPostgresRestore consumes the distinct observation and
// retirement authority. It does not interpret the outage observation as a
// forward cutover receipt. checkPrior must revalidate the exact originally
// observed container and separate data inode before each local effect.
func RetireObservedDormantPostgresRestore(
	ctx context.Context,
	taskRunner runner.Runner,
	input ObservedDormantPostgresRetirementInput,
	checkPrior func(context.Context) error,
) (executionplan.DormantPostgresRetirementReadback, error) {
	var zero executionplan.DormantPostgresRetirementReadback
	if ctx == nil || taskRunner == nil || checkPrior == nil || ctx.Err() != nil {
		return zero, invalidDormantPostgresRetirement()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidDormantPostgresRetirement()
	}
	forward, replacement, observation := input.Forward, input.Replacement, input.Observation
	if forward.Validate() != nil || forward.Executor.Executor != workexecution.Agent ||
		forward.Direction != workexecution.Forward ||
		forward.StartedAt == nil ||
		forward.FinishedAt != nil ||
		replacement.Validate() != nil ||
		replacement.Executor != workexecution.Agent ||
		replacement.HostID != forward.Executor.HostID ||
		replacement.Generation <= forward.Executor.Generation ||
		observation.ShutdownRevision <= 0 ||
		observation.InspectionGrantRevision <= observation.ShutdownRevision ||
		input.ObservationRevision <= observation.InspectionGrantRevision ||
		input.CleanupRevision <= input.ObservationRevision ||
		!observation.PriorData.Valid() ||
		observation.ObservedAt.IsZero() {
		return zero, invalidDormantPostgresRetirement()
	}
	plan := input.Restore.Plan
	reference, err := plan.Reference()
	if err != nil || reference != forward.Input || plan.PriorRuntime == nil ||
		*plan.PriorRuntime != observation.PriorReference {
		return zero, invalidDormantPostgresRetirement()
	}
	prior, err := executionplan.OpenBackingInstancePredecessor(
		input.PriorRuntime,
		plan,
		forward.Executor.HostID,
		input.Restore.VolumeRoot,
	)
	if err != nil || prior.Target.Engine != backingchange.Postgres {
		return zero, invalidDormantPostgresRetirement()
	}
	spec, err := openDormantPostgresSpec(input.Restore)
	if err != nil {
		return zero, err
	}
	dormant := observation.Dormant
	if _, err := dormant.Generation(); err != nil || dormant.Input != plan.CandidateInput ||
		dormant.ArtifactID != spec.artifact.GetArtifactId() ||
		dormant.LocalImageID != spec.image ||
		dormant.ContainerID == prior.Target.ContainerID ||
		dormant.DataVolumeID != spec.data.GetVolumeId() ||
		dormant.DataDockerName != spec.data.GetDockerName() ||
		input.Restore.Adopted.DataDevice != dormant.DataDevice ||
		input.Restore.Adopted.DataInode != dormant.DataInode ||
		prior.AuthorizedVolumeDirectory != spec.artifact.GetAuthorizedVolumeDir() ||
		prior.Target.DataVolumeKey == spec.data.GetComposeName() ||
		observation.PriorData == (backingchange.PostgresStorageIdentity{Device: dormant.DataDevice, Inode: dormant.DataInode}) {
		return zero, invalidDormantPostgresRetirement()
	}
	observer, err := localPostgresRollbackObserver(replacement.AgentID, input.Restore.VolumeRoot)
	if err != nil {
		return zero, err
	}
	at, err := ids.Timestamp(ids.KindAttempt, forward.ID)
	if err != nil {
		return zero, err
	}
	intent, err := hex.DecodeString(forward.Input.SHA256)
	if err != nil {
		return zero, err
	}
	path := environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest{TaskID: forward.TaskID,
		OperationID:  ids.DeriveAt(ids.KindOperation, at, forward.ID, "retire-postgres-observed-dormant"),
		IntentSHA256: intent, VolumeRoot: input.Restore.VolumeRoot, VolumeDir: spec.artifact.GetAuthorizedVolumeDir(),
		VolumeID: dormant.DataVolumeID, ComposeKey: spec.data.GetComposeName()}
	identity := environmentdirectoryhelper.AdoptedManagedVolumeIdentity{
		Device: dormant.DataDevice, Inode: dormant.DataInode, PriorComposeKey: prior.Target.DataVolumeKey,
	}
	if err := retireDormantPostgresArtifacts(ctx, taskRunner, input.Restore, spec, observer, dormant, path, identity, checkPrior); err != nil {
		return zero, err
	}
	if err := checkPrior(ctx); err != nil {
		return zero, err
	}
	return executionplan.DormantPostgresRetirementReadback{
		ForwardAttemptID: forward.ID, VerifiedRevision: input.ObservationRevision, CleanupRevision: input.CleanupRevision,
		ContainerID: dormant.ContainerID, VolumeID: dormant.DataVolumeID, DockerName: dormant.DataDockerName,
		Device: dormant.DataDevice, Inode: dormant.DataInode, ObservedAt: time.Now().UTC(),
	}, nil
}
