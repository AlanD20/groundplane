package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresConsumedEnableOriginalInput struct {
	Retirement      PostgresConsumedEnableRetirementInput
	Retired         executionplan.DormantPostgresRetirementReadback
	RetiredRevision int64
	OriginalApplied []byte
}

type PostgresConsumedEnableOriginalPreflight struct {
	RetiredRevision int64
	Original        executionplan.PostgresOriginalRecoveryFence
	CandidateAbsent bool
	ObservedAt      time.Time
}

type PostgresConsumedEnableOriginalGrant struct {
	Preflight  PostgresConsumedEnableOriginalPreflight
	Revision   int64
	AdmittedAt time.Time
	ExpiresAt  time.Time
	Replay     bool
}

type PostgresConsumedEnableOriginalServing struct {
	RetiredRevision     int64
	StartRevision       int64
	Original            executionplan.PostgresRollbackStartedRuntime
	StableAlias         string
	NetworkName         string
	ServerVersion       string
	PostmasterStartedAt time.Time
	ObservedAt          time.Time
	CandidateAbsent     bool
	ServingPrimary      bool
}

type AdmitPostgresConsumedEnableOriginal func(context.Context, PostgresConsumedEnableOriginalPreflight) (PostgresConsumedEnableOriginalGrant, error)

// StartConsumedEnableOriginal dispatches the one separately admitted original
// restart only after physical absence of the abandoned candidate is proved.
// The Controller must authorize this distinct recovery action.
func StartConsumedEnableOriginal(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresConsumedEnableOriginalInput,
	admit AdmitPostgresConsumedEnableOriginal,
) (PostgresConsumedEnableOriginalServing, error) {
	if admit == nil {
		return PostgresConsumedEnableOriginalServing{}, invalidPostgresConsumedEnableOriginal()
	}
	return runPostgresConsumedEnableOriginal(
		ctx,
		taskRunner,
		input,
		func(ctx context.Context, effects postgresConsumedEnableOriginalEffects) (PostgresConsumedEnableOriginalServing, error) {
			return startPostgresConsumedEnableOriginal(ctx, input, effects, admit)
		},
	)
}

// ObserveConsumedEnableOriginal reconciles the exact prior original Start.
// This path never starts a stopped runtime or changes its restart policy.
func ObserveConsumedEnableOriginal(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresConsumedEnableOriginalInput,
	grant PostgresConsumedEnableOriginalGrant,
) (PostgresConsumedEnableOriginalServing, error) {
	if !grant.Replay || !validPostgresConsumedEnableOriginalGrant(ctx, input, grant) {
		return PostgresConsumedEnableOriginalServing{}, invalidPostgresConsumedEnableOriginal()
	}
	return runPostgresConsumedEnableOriginal(
		ctx,
		taskRunner,
		input,
		func(ctx context.Context, effects postgresConsumedEnableOriginalEffects) (PostgresConsumedEnableOriginalServing, error) {
			return finishPostgresConsumedEnableOriginal(ctx, input, grant, effects)
		},
	)
}

func runPostgresConsumedEnableOriginal(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresConsumedEnableOriginalInput,
	run func(context.Context, postgresConsumedEnableOriginalEffects) (PostgresConsumedEnableOriginalServing, error),
) (_ PostgresConsumedEnableOriginalServing, resultErr error) {
	var zero PostgresConsumedEnableOriginalServing
	if ctx == nil || taskRunner == nil || ctx.Err() != nil {
		return zero, invalidPostgresConsumedEnableOriginal()
	}
	if _, bounded := ctx.Deadline(); !bounded || !validPostgresConsumedEnableRetirement(ctx, input.Retirement) ||
		!validPostgresConsumedEnableRetirementReceipt(input, time.Now()) {
		return zero, invalidPostgresConsumedEnableOriginal()
	}
	inspection, retirement := input.Retirement.Inspection, input.Retirement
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
	artifact, artifactSHA, err := reopenPostgresRollbackAppliedArtifact(
		PostgresRollbackInspectionInput{
			Restore:    dormant,
			PriorInput: inspection.PriorRuntime,
		},
		prior,
		input.OriginalApplied,
	)
	if err != nil {
		return zero, err
	}
	socket, err := requirePostgresRollbackServingSocket(artifact)
	if err != nil {
		return zero, err
	}
	observer, err := localPostgresRollbackObserver(retirement.Scope.Replacement.AgentID, inspection.VolumeRoot)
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
	commands := postgresRollbackAgentRunner{Runner: taskRunner}
	network, err := networkname.New(prior.ConsumerNetworkID)
	if err != nil {
		return zero, err
	}
	networkID, err := inspectDirectRestoreNetwork(
		ctx,
		commands,
		network,
		prior.Target.ProjectID,
		prior.Target.EnvironmentID,
	)
	if err != nil {
		return zero, err
	}
	assertRuntime := func(ctx context.Context, started *backingfence.PostgresRollbackStartedOriginal) error {
		if err := requirePostgresConsumedEnableRetired(ctx, commands, retirement, spec, prior); err != nil {
			return err
		}
		if _, err := readPostgresRollbackOriginalImage(ctx, commands, prior.Target, artifact); err != nil {
			return err
		}
		if err := inspectPostgresRollbackServingSocket(ctx, commands, prior.Target.ContainerID, socket); err != nil {
			return err
		}
		return inspectPostgresConsumedEnableOriginalTopology(
			ctx,
			commands,
			prior,
			observer,
			network,
			networkID,
			socket.DockerName(),
			started,
		)
	}
	pinnedOriginal := postgresConsumedEnablePriorCheck(engine, inspection.VolumeRoot, prior.Target, inspection.Original)
	inspectStarted := func(ctx context.Context, grant PostgresConsumedEnableOriginalGrant, restored bool) (executionplan.PostgresRollbackStartedRuntime, error) {
		var zero executionplan.PostgresRollbackStartedRuntime
		inspect := engine.InspectPostgresRollbackStartedOriginal
		if restored {
			inspect = engine.InspectPostgresRollbackRestoredRestartPolicy
		}
		started, err := inspect(
			ctx,
			prior.Target,
			prior.ConsumerNetworkID,
			networkID,
			grant.AdmittedAt,
			inspection.Original.FinishedAt,
		)
		if err != nil {
			return zero, err
		}
		if err := assertRuntime(ctx, &started); err != nil {
			return zero, err
		}
		data, err := InspectPostgresRetainedData(ctx, inspection.VolumeRoot, prior.Target)
		if err != nil || backingchange.PostgresStorageIdentity(data) != inspection.Original.Data {
			return zero, invalidPostgresConsumedEnableOriginal()
		}
		return executionplan.PostgresRollbackStartedRuntime{
			ContainerID:    started.ContainerID,
			LocalImageID:   prior.Target.ImageID,
			ArtifactSHA256: artifactSHA,
			Storage:        inspection.Original.Data,
			NetworkID:      started.NetworkID,
			EndpointID:     started.EndpointID,
			Address:        started.Address.String(),
			StartedAt:      started.StartedAt.UTC(),
		}, nil
	}
	return run(ctx, postgresConsumedEnableOriginalEffects{
		confirmFence: func(ctx context.Context) error {
			if err := assertRuntime(ctx, nil); err != nil {
				return err
			}
			return pinnedOriginal(ctx)
		},
		start: func(ctx context.Context) error {
			return startPostgresRollbackContainer(ctx, taskRunner, prior.Target.ContainerID)
		},
		inspectStarted: func(ctx context.Context, grant PostgresConsumedEnableOriginalGrant) (executionplan.PostgresRollbackStartedRuntime, error) {
			return inspectStarted(ctx, grant, false)
		},
		probe: func(ctx context.Context, observed executionplan.PostgresRollbackStartedRuntime) (string, time.Time, error) {
			return probePostgresRollbackServing(ctx, commands, observed)
		},
		stableAlias: backingendpoint.New(prior.Target.ServiceID), networkName: network,
		inspectPolicyRuntime: inspectStarted, approvedPolicy: prior.Target.RestartPolicy,
	})
}

func invalidPostgresConsumedEnableOriginal() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL original recovery does not match the retired candidate or its separately granted Start",
	)
}
