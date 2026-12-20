package backupruntime

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresDormantRuntime is the scoped Compose helper operation. It prepares
// the approved runtime without starting it, or inspects the exact retained
// container when the final argument contains a recorded ID.
type PostgresDormantRuntime func(context.Context, *agentpb.BackingChangeAssignment, pginstancebackup.RestoreCandidateTransfer,
	string) (executionplan.DormantBackingCandidate, error)

type PostgresCandidateVerification struct {
	Engine          PostgresInstanceCandidateDependencies
	DormantRuntime  PostgresDormantRuntime
	LookupDormant   func(context.Context) (*agentpb.BackingChangeDormantCandidate, error)
	RecordDormant   func(context.Context, *agentpb.BackingChangeDormantCandidate) error
	ConfirmVerified func(context.Context, *agentpb.BackingChangeDormantCandidate) (int64, error)
}

// VerifyDirectPostgresCandidate executes only the initial VerifyCandidate
// effect. Engine restore, clean stop and adoption precede inspection of the
// dormant serving runtime. The returned receipt has a committed Controller
// acknowledgement. Fencing requires a separate effect grant.
func VerifyDirectPostgresCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	volumeRoot string,
	dependencies PostgresCandidateVerification,
) (backingchange.Receipt, int64, error) {
	if ctx == nil || dependencies.DormantRuntime == nil || dependencies.LookupDormant == nil ||
		dependencies.RecordDormant == nil || dependencies.ConfirmVerified == nil {
		return backingchange.Receipt{}, 0, invalidPostgresInstanceCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, started.Executor)
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	if bound.Plan.Mode != backingchange.Direct || !workexecution.SameAssignment(bound.Attempt, started) {
		return backingchange.Receipt{}, 0, invalidPostgresInstanceCandidate()
	}
	if bound.Plan.Operation == backingchange.ReplaceWithDatabase {
		return verifyDirectPostgresLogicalCandidate(
			ctx,
			assignment,
			bound,
			started,
			effect,
			revision,
			volumeRoot,
			dependencies,
		)
	}
	if err := validatePostgresInstanceCandidateGrant(postgresInstanceCandidateGrant{
		Plan: bound.Plan, Effect: effect, GrantRevision: revision, Executor: started.Executor, Attempt: started,
	}, time.Now()); err != nil {
		return backingchange.Receipt{}, 0, err
	}
	if _, err := postgresCandidateTransferTarget(bound, volumeRoot); err != nil {
		return backingchange.Receipt{}, 0, err
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	existing, err := dependencies.LookupDormant(ctx)
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	var observation executionplan.DormantBackingCandidate
	if existing != nil {
		observation, err = observeRetainedDormantPostgresCandidate(
			ctx,
			assignment,
			bound,
			existing,
			dependencies.DormantRuntime,
		)
	} else {
		observation, err = prepareDormantPostgresCandidate(ctx, assignment, bound, started, effect, revision, volumeRoot, dependencies)
	}
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	if !matchesDormantPostgresInput(observation, bound) {
		return backingchange.Receipt{}, 0, invalidPostgresInstanceCandidate()
	}
	generation, err := observation.Generation()
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	wire := executionplan.EncodeDormantBackingCandidate(observation)
	requireDormant := func(ctx context.Context) error {
		_, err := observeRetainedDormantPostgresCandidate(ctx, assignment, bound, wire, dependencies.DormantRuntime)
		return err
	}
	grant := postgresInstanceCandidateGrant{
		Plan:          bound.Plan,
		Effect:        effect,
		GrantRevision: revision,
		Executor:      started.Executor,
		Attempt:       started,
		VolumeRoot:    volumeRoot,
		RuntimeInput:  assignment.GetRuntimeInput(),
	}
	if err := retirePostgresVerifiedRestoreStage(ctx, grant, bound.Artifact, observation, dependencies.Engine, requireDormant); err != nil {
		return backingchange.Receipt{}, 0, err
	}
	committed, err := dependencies.ConfirmVerified(ctx, wire)
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	if committed <= revision {
		return backingchange.Receipt{}, 0, invalidPostgresInstanceCandidate()
	}
	return backingchange.Receipt{Effect: effect, Observed: generation, Proof: generation.Runtime}, committed, nil
}

func observeRetainedDormantPostgresCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	existing *agentpb.BackingChangeDormantCandidate,
	runtime PostgresDormantRuntime,
) (executionplan.DormantBackingCandidate, error) {
	retained, err := executionplan.DecodeDormantBackingCandidate(existing)
	if err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	if !matchesDormantPostgresInput(retained, bound) {
		return executionplan.DormantBackingCandidate{}, invalidPostgresInstanceCandidate()
	}
	transfer := pginstancebackup.RestoreCandidateTransfer{
		VolumeID:     retained.DataVolumeID,
		DockerVolume: retained.DataDockerName,
		DataDevice:   retained.DataDevice,
		DataInode:    retained.DataInode,
	}
	actual, err := runtime(ctx, assignment, transfer, retained.ContainerID)
	if err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	if actual != retained {
		return executionplan.DormantBackingCandidate{}, invalidPostgresInstanceCandidate()
	}
	return retained, nil
}

func prepareDormantPostgresCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	volumeRoot string,
	dependencies PostgresCandidateVerification,
) (executionplan.DormantBackingCandidate, error) {
	transfer, err := RestorePostgresInstanceCandidate(
		ctx,
		assignment,
		started,
		effect,
		revision,
		volumeRoot,
		dependencies.Engine,
	)
	if err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	observation, err := dependencies.DormantRuntime(ctx, assignment, transfer, "")
	if err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	if !matchesDormantPostgresInput(observation, bound) || observation.DataVolumeID != transfer.VolumeID ||
		observation.DataDockerName != transfer.DockerVolume ||
		observation.DataDevice != transfer.DataDevice ||
		observation.DataInode != transfer.DataInode {
		return executionplan.DormantBackingCandidate{}, invalidPostgresInstanceCandidate()
	}
	if _, err := observation.Generation(); err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	if err := dependencies.RecordDormant(ctx, executionplan.EncodeDormantBackingCandidate(observation)); err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	return observation, nil
}

func matchesDormantPostgresInput(
	observation executionplan.DormantBackingCandidate,
	bound executionplan.BoundBackingChange,
) bool {
	return observation.Input == bound.Plan.CandidateInput && observation.DataVolumeID == bound.Plan.CandidateVolume &&
		observation.ArtifactID == bound.Runtime.GetCompose().GetArtifactId() &&
		observation.LocalImageID == "sha256:"+hex.EncodeToString(bound.Runtime.GetLocalImageIdSha256()) &&
		(bound.Prior == nil || observation.ContainerID != bound.Prior.Target.ContainerID) &&
		(bound.PriorAbsence == nil || bound.PriorAbsence.PriorRuntime == nil || observation.ContainerID != bound.PriorAbsence.PriorRuntime.ContainerID)
}
