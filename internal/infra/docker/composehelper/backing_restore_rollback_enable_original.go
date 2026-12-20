package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresRollbackEnableGrant struct {
	Effect     backingchange.RollbackEffect
	Revision   int64
	AdmittedAt time.Time
	Replay     bool
}

// AdmitPostgresRollbackEnableOriginal commits exactly one original start grant
// under the authenticated rollback attempt. Replay must be set on every later
// response for the same grant, including a retry after a lost response.
type AdmitPostgresRollbackEnableOriginal func(context.Context, PostgresRollbackOriginalReadback) (PostgresRollbackEnableGrant, error)

type PostgresRollbackOriginalStart struct {
	PostgresRollbackOriginalReadback
	Runtime       backingfence.PostgresRollbackStartedOriginal
	GrantRevision int64
	ObservedAt    time.Time
}

type PostgresRollbackEnableInput struct {
	Inspection      PostgresRollbackInspectionInput
	AgentID         string
	OriginalApplied []byte
	Verified        PostgresRollbackOriginalReadback
	Pending         backingchange.RollbackCutover
}

// EnableDirectPostgresRollbackOriginal starts just the retained container. The
// caller authenticates the native rollback and VerifyOriginal receipt and holds
// the runtime lifecycle claim. Docker restart policy remains disabled.
func EnableDirectPostgresRollbackOriginal(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackEnableInput,
	admit AdmitPostgresRollbackEnableOriginal,
) (PostgresRollbackOriginalStart, error) {
	if taskRunner == nil || admit == nil || !validPostgresRollbackEnableInput(ctx, input) {
		return PostgresRollbackOriginalStart{}, invalidPostgresRollbackEnable()
	}
	stopped := func(ctx context.Context) (PostgresRollbackOriginalReadback, error) {
		return ReinspectDirectPostgresRollbackOriginal(ctx, taskRunner, input.Inspection, input.OriginalApplied,
			input.Verified.PostgresRollbackFencedPair, input.AgentID)
	}
	return enablePostgresRollbackOriginal(ctx, input, admit, postgresRollbackEnableEffects{
		stopped: stopped,
		start: func(ctx context.Context, id string) error {
			if input.Inspection.Restore.Plan.Operation == backingchange.ChangeRuntime {
				if err := preparePostgresRollbackOriginalAttachment(ctx, taskRunner, input.Inspection, id); err != nil {
					return err
				}
				if err := requirePostgresRollbackStillStopped(ctx, input.Verified, stopped); err != nil {
					return err
				}
			}
			return startPostgresRollbackContainer(ctx, taskRunner, id)
		},
		running: func(ctx context.Context, grant PostgresRollbackEnableGrant) (PostgresRollbackOriginalStart, error) {
			return inspectPostgresRollbackOriginalStart(ctx, taskRunner, input, grant)
		},
	})
}

// ReconcileDirectPostgresRollbackOriginal uses a previously committed grant to
// read the exact resulting Docker generation. It cannot issue a Docker start.
func ReconcileDirectPostgresRollbackOriginal(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackEnableInput,
	grant PostgresRollbackEnableGrant,
) (PostgresRollbackOriginalStart, error) {
	if taskRunner == nil || !validPostgresRollbackEnableInput(ctx, input) ||
		!validPostgresRollbackEnableGrant(ctx, input, grant) {
		return PostgresRollbackOriginalStart{}, invalidPostgresRollbackEnable()
	}
	return inspectPostgresRollbackOriginalStart(ctx, taskRunner, input, grant)
}

type postgresRollbackEnableEffects struct {
	stopped func(context.Context) (PostgresRollbackOriginalReadback, error)
	start   func(context.Context, string) error
	running func(context.Context, PostgresRollbackEnableGrant) (PostgresRollbackOriginalStart, error)
}

func enablePostgresRollbackOriginal(
	ctx context.Context,
	input PostgresRollbackEnableInput,
	admit AdmitPostgresRollbackEnableOriginal,
	docker postgresRollbackEnableEffects,
) (PostgresRollbackOriginalStart, error) {
	if err := requirePostgresRollbackStillStopped(ctx, input.Verified, docker.stopped); err != nil {
		return PostgresRollbackOriginalStart{}, err
	}
	grant, err := admit(ctx, input.Verified)
	if err != nil {
		return PostgresRollbackOriginalStart{}, err
	}
	if !validPostgresRollbackEnableGrant(ctx, input, grant) {
		return PostgresRollbackOriginalStart{}, invalidPostgresRollbackEnable()
	}
	if !grant.Replay {
		if err := requirePostgresRollbackStillStopped(ctx, input.Verified, docker.stopped); err != nil {
			return PostgresRollbackOriginalStart{}, err
		}
		if err := ctx.Err(); err != nil {
			return PostgresRollbackOriginalStart{}, err
		}
		// The daemon can commit a start before the command loses its response.
		// The only proof is readback, and the admitted action is never retried.
		_ = docker.start(ctx, input.Verified.Original.ContainerID)
	}
	return docker.running(ctx, grant)
}

func requirePostgresRollbackStillStopped(ctx context.Context, verified PostgresRollbackOriginalReadback,
	read func(context.Context) (PostgresRollbackOriginalReadback, error),
) error {
	observed, err := read(ctx)
	if err != nil {
		return err
	}
	if observed.OriginalImageID != verified.OriginalImageID ||
		observed.OriginalArtifactSHA256 != verified.OriginalArtifactSHA256 ||
		!samePostgresRollbackFencedPair(verified.PostgresRollbackFencedPair, observed.PostgresRollbackFencedPair) {
		return invalidPostgresRollbackEnable()
	}
	return nil
}

func validPostgresRollbackEnableInput(ctx context.Context, input PostgresRollbackEnableInput) bool {
	if ctx == nil || ctx.Err() != nil {
		return false
	}
	_, bounded := ctx.Deadline()
	return bounded && len(input.Pending.Receipts) == 2 && input.Pending.Pending != nil &&
		input.Pending.Pending.Step == backingchange.EnableOriginal && input.Pending.Validate(input.Inspection.Rollback) == nil
}

func validPostgresRollbackEnableGrant(
	ctx context.Context,
	input PostgresRollbackEnableInput,
	grant PostgresRollbackEnableGrant,
) bool {
	deadline, bounded := ctx.Deadline()
	lastStop := input.Verified.Candidate.FinishedAt
	if input.Verified.Original.FinishedAt.After(lastStop) {
		lastStop = input.Verified.Original.FinishedAt
	}
	return bounded && input.Pending.Pending != nil && grant.Effect == *input.Pending.Pending && grant.Revision > 0 &&
		grant.AdmittedAt.After(lastStop) && grant.AdmittedAt.Before(deadline) && !grant.AdmittedAt.After(time.Now())
}

func invalidPostgresRollbackEnable() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL rollback original start needs the exact verified runtimes and committed start grant",
	)
}
