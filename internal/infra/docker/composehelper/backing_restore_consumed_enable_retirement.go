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
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresConsumedEnableRetirementInput struct {
	Inspection         PostgresConsumedEnableInspectionInput
	Scope              executionplan.InterruptedPostgresOriginalRecoveryScope
	Observation        executionplan.InterruptedPostgresOriginalRecoveryObservation
	InspectionRevision int64
	CleanupRevision    int64
	CleanupAdmittedAt  time.Time
	Replay             bool
}

// RetirePostgresConsumedEnableCandidate consumes only the candidate retirement
// grant. Replay checks complete absence and does not retry local effects.
func RetirePostgresConsumedEnableCandidate(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresConsumedEnableRetirementInput,
) (_ executionplan.DormantPostgresRetirementReadback, resultErr error) {
	var zero executionplan.DormantPostgresRetirementReadback
	if taskRunner == nil || !validPostgresConsumedEnableRetirement(ctx, input) {
		return zero, invalidDormantPostgresRetirement()
	}
	inspection, scope := input.Inspection, input.Scope
	prior, err := executionplan.OpenBackingInstancePredecessor(
		inspection.PriorRuntime,
		inspection.Plan,
		inspection.HostID,
		inspection.VolumeRoot,
	)
	if err != nil {
		return zero, err
	}
	dormant, spec, err := openPostgresConsumedEnable(inspection, prior)
	if err != nil {
		return zero, err
	}
	engine, err := backingfence.New(inspection.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	checkPrior := postgresConsumedEnablePriorCheck(engine, inspection.VolumeRoot, prior.Target, inspection.Original)
	if err := checkPrior(ctx); err != nil {
		return zero, err
	}
	commands := postgresRollbackAgentRunner{Runner: taskRunner}
	candidate := inspection.Candidate
	verifyCandidate := func(ctx context.Context) error {
		policy, err := inspectPostgresConsumedEnableCandidate(ctx, commands, spec, candidate, dormant.Adopted)
		if err != nil {
			return err
		}
		if policy != input.Observation.CandidateRestartPolicy {
			return invalidDormantPostgresRetirement()
		}
		return nil
	}
	if input.Replay {
		if err := requirePostgresConsumedEnableRetired(ctx, commands, input, spec, prior); err != nil {
			return zero, err
		}
	} else if err := applyPostgresConsumedEnableRetirement(ctx, commands, input, spec, prior, checkPrior, verifyCandidate); err != nil {
		return zero, err
	}
	if err := checkPrior(ctx); err != nil {
		return zero, err
	}
	return executionplan.DormantPostgresRetirementReadback{
		ForwardAttemptID: scope.Forward.ID, VerifiedRevision: input.InspectionRevision, CleanupRevision: input.CleanupRevision,
		ContainerID: candidate.ContainerID, VolumeID: candidate.DataVolumeID, DockerName: candidate.DataDockerName,
		Device: candidate.DataDevice, Inode: candidate.DataInode, ObservedAt: time.Now().UTC(),
	}, nil
}

func validPostgresConsumedEnableRetirement(ctx context.Context, input PostgresConsumedEnableRetirementInput) bool {
	if ctx == nil || ctx.Err() != nil {
		return false
	}
	deadline, bounded := ctx.Deadline()
	scope, observation, inspection := input.Scope, input.Observation, input.Inspection
	forward, replacement := scope.Forward, scope.Replacement
	reference, err := inspection.Plan.Reference()
	return bounded && err == nil && reference == forward.Input && forward.Validate() == nil &&
		replacement.Validate() == nil &&
		forward.Direction == workexecution.Forward &&
		forward.Executor.Executor == workexecution.Agent &&
		replacement.Executor == workexecution.Agent &&
		forward.StartedAt != nil &&
		forward.FinishedAt == nil &&
		replacement.HostID == forward.Executor.HostID &&
		replacement.HostID == inspection.HostID &&
		replacement.Generation > forward.Executor.Generation &&
		scope.StartDispatchRevision > scope.EnableGrantRevision &&
		input.InspectionRevision > scope.StartDispatchRevision &&
		input.CleanupRevision > input.InspectionRevision &&
		observation.CandidateNeverStarted &&
		observation.CandidateEndpointAbsent &&
		observation.Candidate == inspection.Candidate &&
		samePostgresConsumedEnableOriginal(observation.Original, inspection.Original) &&
		(observation.CandidateRestartPolicy == "no" || observation.CandidateRestartPolicy == "unless-stopped") &&
		!scope.DispatchAdmittedAt.IsZero() &&
		!observation.ObservedAt.Before(scope.DispatchAdmittedAt) &&
		!input.CleanupAdmittedAt.Before(observation.ObservedAt) &&
		input.CleanupAdmittedAt.Before(deadline)
}

func samePostgresConsumedEnableOriginal(left, right executionplan.PostgresOriginalRecoveryFence) bool {
	return left.ContainerID == right.ContainerID && left.StartedAt.Equal(right.StartedAt) &&
		left.FinishedAt.Equal(right.FinishedAt) && left.Data == right.Data
}

func applyPostgresConsumedEnableRetirement(
	ctx context.Context,
	commands runner.Runner,
	input PostgresConsumedEnableRetirementInput,
	spec dormantPostgresSpec,
	prior backingchange.DirectPredecessor,
	checkPrior, verifyCandidate func(context.Context) error,
) error {
	path, inode, err := postgresConsumedEnableRetirementPath(input, spec, prior)
	if err != nil {
		return err
	}
	observer, err := localPostgresRollbackObserver(input.Scope.Replacement.AgentID, input.Inspection.VolumeRoot)
	if err != nil {
		return err
	}
	candidate := input.Inspection.Candidate
	if err := retireDormantPostgresArtifactsWithVerifier(ctx, commands, spec, observer, candidate, path, inode, checkPrior, verifyCandidate); err != nil {
		return err
	}
	return inspectPostgresConsumedEnableNetwork(ctx, commands, spec, candidate.ContainerID)
}

// requirePostgresConsumedEnableRetired independently checks exact candidate and
// adopted storage absence. It cannot change local state or trust a prior proof
// alone. Original runtime state is checked separately by the caller.
func requirePostgresConsumedEnableRetired(
	ctx context.Context,
	commands runner.Runner,
	input PostgresConsumedEnableRetirementInput,
	spec dormantPostgresSpec,
	prior backingchange.DirectPredecessor,
) error {
	path, inode, err := postgresConsumedEnableRetirementPath(input, spec, prior)
	if err != nil {
		return err
	}
	observer, err := localPostgresRollbackObserver(input.Scope.Replacement.AgentID, input.Inspection.VolumeRoot)
	if err != nil {
		return err
	}
	candidate := input.Inspection.Candidate
	state, err := postgresDormantRetirementDockerState(ctx, commands, spec, candidate.ContainerID, observer)
	if err != nil {
		return err
	}
	present, err := (environmentdirectoryhelper.Creator{}).InspectAdoptedManagedVolume(ctx, path, inode)
	if err != nil {
		return err
	}
	if state != (dormantPostgresRetirementState{}) || present {
		return invalidDormantPostgresRetirement()
	}
	return inspectPostgresConsumedEnableNetwork(ctx, commands, spec, candidate.ContainerID)
}

func postgresConsumedEnableRetirementPath(
	input PostgresConsumedEnableRetirementInput,
	spec dormantPostgresSpec,
	prior backingchange.DirectPredecessor,
) (environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest, environmentdirectoryhelper.AdoptedManagedVolumeIdentity, error) {
	forward := input.Scope.Forward
	at, err := ids.Timestamp(ids.KindAttempt, forward.ID)
	if err != nil {
		return environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest{}, environmentdirectoryhelper.AdoptedManagedVolumeIdentity{}, err
	}
	intent, err := hex.DecodeString(forward.Input.SHA256)
	if err != nil {
		return environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest{}, environmentdirectoryhelper.AdoptedManagedVolumeIdentity{}, err
	}
	candidate := input.Inspection.Candidate
	path := environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest{TaskID: forward.TaskID,
		OperationID:  ids.DeriveAt(ids.KindOperation, at, forward.ID, "retire-postgres-consumed-enable"),
		IntentSHA256: intent, VolumeRoot: input.Inspection.VolumeRoot, VolumeDir: spec.artifact.AuthorizedVolumeDir,
		VolumeID: candidate.DataVolumeID, ComposeKey: spec.data.ComposeName}
	inode := environmentdirectoryhelper.AdoptedManagedVolumeIdentity{
		Device:          candidate.DataDevice,
		Inode:           candidate.DataInode,
		PriorComposeKey: prior.Target.DataVolumeKey,
	}
	return path, inode, nil
}
