package composehelper

import (
	"context"
	"crypto/sha256"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PostgresRestoreStartIntent binds the authenticated Controller effect to the
// durable dormant serving-container evidence before any start is attempted.
type PostgresRestoreStartIntent struct {
	Effect   backingchange.Effect
	Prepared DormantPostgresRestore
}

type PostgresRestoreStartGuard struct {
	// VerifyFence independently checks the exact predecessor is still unable
	// to write (or proves approved absence). The last invocation immediately
	// precedes dispatch of the only authorized Docker start.
	VerifyFence func(context.Context, PostgresRestoreStartIntent) error
	// VerifyStartedFence may attest a different read-only census after the
	// candidate itself becomes an authorized network occupant.
	VerifyStartedFence func(context.Context, PostgresRestoreStartIntent, StartedPostgresRestore) error
	// RecordStart grants the first durable dispatch claim only. A replay of
	// an existing claim, even with the same bytes, must refuse dispatch.
	RecordStart func(context.Context, PostgresRestoreStartIntent) error
}

// StartedPostgresRestore records Docker process and network identity only.
// PostgreSQL protocol readiness requires VerifyServingPostgresRestore.
type StartedPostgresRestore = executionplan.StartedBackingPostgresCandidate

func EnableDormantPostgresRestore(ctx context.Context, taskRunner runner.Runner, input DormantPostgresRestoreInput,
	intent PostgresRestoreStartIntent, guard PostgresRestoreStartGuard,
) (StartedPostgresRestore, error) {
	if guard.VerifyFence == nil || guard.RecordStart == nil {
		return StartedPostgresRestore{}, invalidPostgresRestoreEnable()
	}
	spec, err := openPostgresRestoreEnable(ctx, taskRunner, input, intent)
	if err != nil {
		return StartedPostgresRestore{}, err
	}
	return enablePreparedPostgres(
		ctx,
		taskRunner,
		spec,
		intent,
		guard,
		func(ctx context.Context) (postgresRestoreRuntime, error) {
			return inspectPostgresRestoreRuntime(ctx, taskRunner, spec, intent.Prepared)
		},
	)
}

// ObserveStartedPostgresRestore reconciles an already-claimed start after a
// lost acknowledgement. It never issues a start on a still-created container.
func ObserveStartedPostgresRestore(ctx context.Context, taskRunner runner.Runner, input DormantPostgresRestoreInput,
	intent PostgresRestoreStartIntent, verifyFence func(context.Context, PostgresRestoreStartIntent) error,
) (StartedPostgresRestore, error) {
	if verifyFence == nil {
		return StartedPostgresRestore{}, invalidPostgresRestoreEnable()
	}
	spec, err := openPostgresRestoreEnable(ctx, taskRunner, input, intent)
	if err != nil {
		return StartedPostgresRestore{}, err
	}
	started, err := observeStartedPostgres(ctx, taskRunner, spec, intent.Prepared)
	if err != nil {
		return StartedPostgresRestore{}, err
	}
	if err := verifyFence(ctx, intent); err != nil {
		return StartedPostgresRestore{}, err
	}
	return started, nil
}

func openPostgresRestoreEnable(ctx context.Context, taskRunner runner.Runner, input DormantPostgresRestoreInput,
	intent PostgresRestoreStartIntent,
) (dormantPostgresSpec, error) {
	effect := intent.Effect
	planRef, err := input.Plan.Reference()
	generation, generationErr := intent.Prepared.Generation()
	if err != nil || effect.Plan != planRef || effect.Step != backingchange.EnableCandidate || effect.Sequence != 4 ||
		generationErr != nil || effect.Target != generation || effect.Target.VolumeID != input.Plan.CandidateVolume ||
		effect.After.Validate() != nil || effect.CandidateInput != (workexecution.Input{}) || effect.FinalCommit != (workexecution.Input{}) ||
		effect.EndpointEpoch != 0 {
		return dormantPostgresSpec{}, invalidPostgresRestoreEnable()
	}
	return openPreparedPostgres(ctx, taskRunner, input, intent.Prepared)
}

func openPreparedPostgres(ctx context.Context, taskRunner runner.Runner, input DormantPostgresRestoreInput,
	prepared DormantPostgresRestore,
) (dormantPostgresSpec, error) {
	if ctx == nil || taskRunner == nil || len(prepared.ContainerID) != 64 ||
		!validComponentContainerID(prepared.ContainerID) ||
		prepared.Input != input.Plan.CandidateInput ||
		prepared.DataVolumeID != input.Adopted.VolumeID ||
		prepared.DataDockerName != input.Adopted.DockerVolume ||
		prepared.DataDevice != input.Adopted.DataDevice ||
		prepared.DataInode != input.Adopted.DataInode ||
		prepared.ConfigSHA256 == ([sha256.Size]byte{}) {
		return dormantPostgresSpec{}, invalidPostgresRestoreEnable()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return dormantPostgresSpec{}, invalidPostgresRestoreEnable()
	}
	if err := ctx.Err(); err != nil {
		return dormantPostgresSpec{}, err
	}
	spec, err := openDormantPostgresSpec(input)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	if spec.artifact.ArtifactId != prepared.ArtifactID || spec.image != prepared.LocalImageID {
		return dormantPostgresSpec{}, invalidPostgresRestoreEnable()
	}
	hash, err := dormantPostgresConfigHash(ctx, taskRunner, spec)
	if err != nil {
		return dormantPostgresSpec{}, postgresRestoreCommandError(
			err,
			"Docker Compose could not hash the reviewed PostgreSQL restore configuration",
		)
	}
	if hash != prepared.ConfigSHA256 {
		return dormantPostgresSpec{}, foreignDormantPostgresRestore()
	}
	return spec, nil
}

func enablePreparedPostgres(
	ctx context.Context,
	taskRunner runner.Runner,
	spec dormantPostgresSpec,
	intent PostgresRestoreStartIntent,
	guard PostgresRestoreStartGuard,
	inspect func(context.Context) (postgresRestoreRuntime, error),
) (StartedPostgresRestore, error) {
	prepared := intent.Prepared
	observed, err := inspect(ctx)
	if err != nil {
		return StartedPostgresRestore{}, err
	}
	if !neverStartedPostgres(observed.State) {
		return StartedPostgresRestore{}, postgresRestoreStartUncertain()
	}
	if !observed.inactiveNetwork(spec) {
		return StartedPostgresRestore{}, foreignDormantPostgresRestore()
	}
	if err := guard.VerifyFence(ctx, intent); err != nil {
		return StartedPostgresRestore{}, err
	}
	if err := guard.RecordStart(ctx, intent); err != nil {
		return StartedPostgresRestore{}, err
	}
	beforeStart, err := inspect(ctx)
	if err != nil {
		return StartedPostgresRestore{}, err
	}
	if !neverStartedPostgres(beforeStart.State) || !beforeStart.inactiveNetwork(spec) ||
		beforeStart.SelectedNetwork != observed.SelectedNetwork {
		return StartedPostgresRestore{}, postgresRestoreStartUncertain()
	}
	if err := guard.VerifyFence(ctx, intent); err != nil {
		return StartedPostgresRestore{}, err
	}
	if err := ctx.Err(); err != nil {
		return StartedPostgresRestore{}, err
	}
	result, startErr := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "start", prepared.ContainerID}})
	defer clear(result.Stdout)
	if startErr == nil && strings.TrimSpace(string(result.Stdout)) != prepared.ContainerID {
		startErr = postgresRestoreStartUncertain()
	}
	// A failed CLI response can follow a successful Docker start. Inspect the
	// same ID; the consumed dispatch claim can never launch it a second time.
	afterStart, err := inspect(ctx)
	var started StartedPostgresRestore
	if err == nil {
		if afterStart.SelectedNetwork != beforeStart.SelectedNetwork {
			err = postgresRestoreStartUncertain()
		} else {
			started, err = afterStart.started(spec, prepared)
		}
	}
	if err != nil {
		if startErr != nil {
			return StartedPostgresRestore{}, postgresRestoreCommandError(
				startErr,
				"Docker could not confirm dispatch of the PostgreSQL restore candidate start",
			)
		}
		return StartedPostgresRestore{}, err
	}
	if err := confirmPostgresStartedFence(ctx, guard, intent, started); err != nil {
		return StartedPostgresRestore{}, err
	}
	return started, nil
}

func confirmPostgresStartedFence(
	ctx context.Context,
	guard PostgresRestoreStartGuard,
	intent PostgresRestoreStartIntent,
	started StartedPostgresRestore,
) error {
	if guard.VerifyStartedFence != nil {
		return guard.VerifyStartedFence(ctx, intent, started)
	}
	return guard.VerifyFence(ctx, intent)
}

func invalidPostgresRestoreEnable() error {
	return errs.New(
		errs.KindValidationFailed,
		"postgres restore start requires its authenticated EnableCandidate effect and exact prepared candidate",
	)
}

func postgresRestoreStartUncertain() error {
	return errs.New(
		errs.KindStateConflict,
		"postgres restore candidate start is unconfirmed; only exact runtime reconciliation is safe",
	)
}

func postgresRestoreCommandError(err error, message string) error {
	if kind, _ := errs.KindOf(err); kind == errs.KindRequestFailed {
		return errs.New(kind, message)
	}
	return err
}
