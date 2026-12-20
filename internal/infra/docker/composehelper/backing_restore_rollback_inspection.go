package composehelper

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PostgresRollbackInspectionInput carries the exact typed observations opened
// by the forward ledger owner. The caller must authenticate both receipt
// payloads against CompletedForward under the exclusive lifecycle claim.
type PostgresRollbackInspectionInput struct {
	Restore                  DormantPostgresRestoreInput
	HostID                   string
	PriorInput               []byte
	Rollback                 backingchange.RollbackPlan
	CompletedForward         backingchange.Cutover
	Original                 PostgresRollbackOriginal
	Serving                  PostgresRollbackServing
	OriginalRuntime          *backingchange.DirectPredecessor
	OriginalReplication      *backingchange.PostgresReplicationRuntimePin
	OriginalReplicationFence *backingchange.PostgresReplicationWriterFenceObservation
}

type PostgresRollbackOriginal struct {
	Receipt     backingchange.Receipt
	ContainerID string
	StoppedAt   time.Time
	Data        PostgresDataIdentity
}

type PostgresRollbackServing struct {
	Receipt     backingchange.Receipt
	Observation executionplan.PostgresServingObservation
}

type PostgresRollbackInspection struct {
	Original     backingfence.Observation
	OriginalData PostgresDataIdentity
	Serving      StartedPostgresRestore
}

// InspectDirectPostgresRollback proves that the original remains fenced at the
// recorded clean exit and that the accepted replacement is still the serving
// Docker generation. It performs no Docker writes or credential access.
func InspectDirectPostgresRollback(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackInspectionInput,
) (
	_ PostgresRollbackInspection, resultErr error,
) {
	if taskRunner == nil {
		return PostgresRollbackInspection{}, invalidPostgresRollbackInspection()
	}
	prior, err := validateDirectPostgresRollbackInspection(input)
	if err != nil {
		return PostgresRollbackInspection{}, err
	}
	// This rollback runs in the Agent, which lacks the Compose helper's tmpfs.
	taskRunner = postgresRollbackAgentRunner{Runner: taskRunner}
	started := input.Serving.Observation.Candidate
	spec, err := openPreparedPostgresRollbackCandidate(ctx, taskRunner, input)
	if err != nil {
		return PostgresRollbackInspection{}, err
	}
	if started.Network != spec.network || !matchesPostgresLifecycleZone(spec, prior.ConsumerNetworkID) {
		return PostgresRollbackInspection{}, invalidPostgresRollbackInspection()
	}
	engine, err := backingfence.New(input.Restore.VolumeRoot)
	if err != nil {
		return PostgresRollbackInspection{}, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return inspectDirectPostgresRollback(ctx, prior.Target, input.Original, started, postgresRollbackInspectors{
		original: engine.Inspect,
		data: func(ctx context.Context, target backingchange.FenceTarget) (PostgresDataIdentity, error) {
			return InspectPostgresRetainedData(ctx, input.Restore.VolumeRoot, target)
		},
		serving: func(ctx context.Context) (StartedPostgresRestore, error) {
			current, err := inspectPostgresRestoreRuntime(ctx, taskRunner, spec, started.Prepared)
			if err != nil {
				return StartedPostgresRestore{}, err
			}
			if current.healthStatus() != "healthy" {
				return StartedPostgresRestore{}, invalidPostgresRollbackInspection()
			}
			return current.started(spec, started.Prepared)
		},
		membership: func(ctx context.Context) error {
			if input.OriginalReplicationFence != nil {
				intent := input.OriginalReplicationFence.Intent
				consumer := intent.Binding.Serving
				attached, err := readStoppedPostgresRollbackAttachment(
					ctx, taskRunner, input, prior.Target, consumer, intent.Private,
				)
				if err != nil {
					return err
				}
				if attached == consumer.NetworkID {
					return invalidPostgresRollbackInspection()
				}
			}
			return inspectPostgresRollbackWorkloads(
				ctx,
				taskRunner,
				spec,
				prior.Target.ContainerID,
				started.Prepared.ContainerID,
			)
		},
	})
}

func validateDirectPostgresRollbackInspection(
	input PostgresRollbackInspectionInput,
) (backingchange.DirectPredecessor, error) {
	var zero backingchange.DirectPredecessor
	plan, forward := input.Restore.Plan, input.CompletedForward
	original, serving := input.Original, input.Serving
	if plan.Mode != backingchange.Direct ||
		plan.Operation != backingchange.RestoreInstance && plan.Operation != backingchange.ChangeRuntime &&
			plan.Operation != backingchange.ReplaceWithDatabase ||
		input.Rollback.ValidateForward(plan, forward) != nil ||
		forward.Pending != nil ||
		len(forward.Receipts) != 6 ||
		original.Receipt != forward.Receipts[1] ||
		original.Receipt.Effect.Step != backingchange.FenceOriginal ||
		serving.Receipt != forward.Receipts[5] ||
		serving.Receipt.Effect.Step != backingchange.VerifyServing ||
		original.Data.Device == 0 ||
		original.Data.Inode == 0 ||
		original.StoppedAt.IsZero() ||
		original.StoppedAt.Location() != time.UTC ||
		serving.Observation.Validate() != nil {
		return zero, invalidPostgresRollbackInspection()
	}
	prior, err := openPostgresRollbackPredecessor(input)
	if err != nil {
		return zero, err
	}
	started := serving.Observation.Candidate
	generation, err := started.Prepared.Generation()
	if err != nil || generation != input.Rollback.Candidate || generation != serving.Receipt.Observed ||
		prior.Target.Engine != backingchange.Postgres || original.ContainerID != prior.Target.ContainerID ||
		original.StoppedAt.Before(prior.Target.StartedAt) ||
		plan.Operation != backingchange.ChangeRuntime && original.StoppedAt.After(started.StartedAt) ||
		plan.Operation == backingchange.ChangeRuntime && original.StoppedAt.Before(serving.Observation.ObservedAt) ||
		started.Prepared.ContainerID == prior.Target.ContainerID || started.Prepared.DataVolumeID == prior.Target.DataVolumeID ||
		(original.Data == (PostgresDataIdentity{Device: started.Prepared.DataDevice, Inode: started.Prepared.DataInode})) {
		return zero, invalidPostgresRollbackInspection()
	}
	return prior, nil
}

func openPostgresRollbackPredecessor(input PostgresRollbackInspectionInput) (backingchange.DirectPredecessor, error) {
	plan := input.Restore.Plan
	if plan.Operation == backingchange.ChangeRuntime {
		if input.OriginalRuntime == nil || input.OriginalReplication == nil || input.OriginalReplicationFence == nil ||
			backingchange.PostgresStorageIdentity(input.Original.Data) != input.OriginalReplication.Storage {
			return backingchange.DirectPredecessor{}, invalidPostgresRollbackInspection()
		}
		fence := input.OriginalReplicationFence
		proof, err := fence.Reference()
		consumer := fence.Intent.Binding.Serving
		name, netErr := networkname.New(input.OriginalRuntime.ConsumerNetworkID)
		if err != nil || proof != input.Original.Receipt.Proof ||
			fence.Intent.Effect != input.Original.Receipt.Effect ||
			fence.Intent.Original != *input.OriginalReplication ||
			fence.Intent.Binding.Mode != backingchange.Direct ||
			input.Serving.Observation.Candidate.NetworkID != consumer.NetworkID {
			return backingchange.DirectPredecessor{}, invalidPostgresRollbackInspection()
		}
		if netErr != nil || name != input.Serving.Observation.Candidate.Network ||
			consumer.Network != input.OriginalRuntime.ConsumerNetworkID {
			return backingchange.DirectPredecessor{}, invalidPostgresRollbackInspection()
		}
		return executionplan.OpenPostgresRollbackOriginalPredecessor(
			input.PriorInput,
			plan,
			input.HostID,
			input.Restore.VolumeRoot,
			*input.OriginalRuntime,
			input.OriginalReplication,
		)
	}
	if input.OriginalRuntime != nil || input.OriginalReplication != nil || input.OriginalReplicationFence != nil {
		return backingchange.DirectPredecessor{}, invalidPostgresRollbackInspection()
	}
	return executionplan.OpenBackingInstancePredecessor(input.PriorInput, plan, input.HostID, input.Restore.VolumeRoot)
}

type postgresRollbackInspectors struct {
	original   func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error)
	data       func(context.Context, backingchange.FenceTarget) (PostgresDataIdentity, error)
	serving    func(context.Context) (StartedPostgresRestore, error)
	membership func(context.Context) error
}

func inspectDirectPostgresRollback(
	ctx context.Context,
	prior backingchange.FenceTarget,
	original PostgresRollbackOriginal,
	accepted StartedPostgresRestore,
	inspect postgresRollbackInspectors,
) (PostgresRollbackInspection, error) {
	var zero PostgresRollbackInspection
	var result PostgresRollbackInspection
	for range 2 {
		actual, err := inspect.serving(ctx)
		if err != nil {
			return zero, err
		}
		if actual != accepted {
			return zero, invalidPostgresRollbackInspection()
		}
		storage, err := inspect.data(ctx, prior)
		if err != nil {
			return zero, err
		}
		if storage != original.Data {
			return zero, invalidPostgresRollbackInspection()
		}
		fenced, err := inspect.original(ctx, prior)
		if err != nil {
			return zero, err
		}
		if !isRecordedPostgresRollbackOriginal(fenced, prior, original) {
			return zero, invalidPostgresRollbackInspection()
		}
		if err := inspect.membership(ctx); err != nil {
			return zero, err
		}
		result = PostgresRollbackInspection{Original: fenced, OriginalData: storage, Serving: actual}
	}
	if err := ctx.Err(); err != nil {
		return PostgresRollbackInspection{}, err
	}
	return result, nil
}

func isRecordedPostgresRollbackOriginal(
	observed backingfence.Observation,
	prior backingchange.FenceTarget,
	original PostgresRollbackOriginal,
) bool {
	return observed.ContainerID == prior.ContainerID && observed.Status == backingfence.Exited && observed.Fenced() &&
		observed.ExitCode == 0 && observed.StartedAt.Equal(prior.StartedAt) && observed.FinishedAt.Equal(original.StoppedAt)
}

func inspectPostgresRollbackWorkloads(
	ctx context.Context,
	taskRunner runner.Runner,
	spec dormantPostgresSpec,
	original, candidate string,
) error {
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc",
			"--filter=label=com.groundplane.managed=true", "--filter=label=com.groundplane.kind=service",
			"--filter=label=com.groundplane.environment-id=" + spec.artifact.OwnerId,
			"--filter=label=com.groundplane.service-id=" + spec.service.ServiceId}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	ids := strings.Fields(string(result.Stdout))
	if len(ids) != 2 || !((ids[0] == original && ids[1] == candidate) || (ids[1] == original && ids[0] == candidate)) {
		return invalidPostgresRollbackInspection()
	}
	return nil
}

func invalidPostgresRollbackInspection() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct PostgreSQL rollback requires its exact retained clean-stop and still-serving replacement",
	)
}
