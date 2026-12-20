package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupartifact"
	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const instanceSourceCleanupTimeout = time.Minute

type verifiedPostgresCandidate struct {
	Receipt backingchange.Receipt
	Dormant executionplan.DormantBackingCandidate
}

// ConfirmDirectPostgresCandidate composes native grant delivery, the confined
// download and database adapters, and the pinned Compose helper. An assignment
// that already carries a verified receipt can proceed without rerunning setup.
func (exchange *nativeExchange) ConfirmDirectPostgresCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	volumeRoot string,
	staging *backupruntime.Staging,
	compose *composehelpercontainer.Executor,
) (verifiedPostgresCandidate, error) {
	var zero verifiedPostgresCandidate
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	if ctx == nil || started.StartedAt == nil || !workexecution.SameAssignment(bound.Attempt, started) ||
		bound.Plan.Mode != backingchange.Direct || executionplan.ValidatePostgresBackingRestoreArtifact(bound.Plan, bound.Artifact) != nil {
		return zero, errs.New(
			errs.KindStateConflict,
			"postgres candidate confirmation requires the exact started Direct restore",
		)
	}
	if len(bound.Cutover.Receipts) != 0 {
		if bound.VerifiedPostgresCandidate == nil {
			return zero, errs.New(
				errs.KindStateConflict,
				"verified postgres candidate observation is unavailable in the native assignment",
			)
		}
		return validateVerifiedPostgresCandidate(bound.Cutover.Receipts[0], *bound.VerifiedPostgresCandidate)
	}
	if staging == nil || compose == nil {
		return zero, errs.New(
			errs.KindStateConflict,
			"postgres candidate confirmation requires its local staging and Compose owners",
		)
	}
	if err := verifyDirectPostgresGeneratedFile(ctx, bound, volumeRoot); err != nil {
		return zero, err
	}
	cutover := bound.Cutover
	if cutover.Pending == nil {
		cutover, err = cutover.Begin(bound.Plan)
		if err != nil {
			return zero, err
		}
	}
	effect := *cutover.Pending
	revision, replay, err := exchange.BackingChangeGrant(ctx, started, effect)
	if err != nil {
		return zero, err
	}
	if bound.PendingGrantRevision != 0 && (!replay || revision != bound.PendingGrantRevision) {
		return zero, errs.New(errs.KindStateConflict, "postgres candidate grant changed during native resume")
	}
	var dormant executionplan.DormantBackingCandidate
	observe := func(ctx context.Context, assignment *agentpb.BackingChangeAssignment, adopted pginstancebackup.RestoreCandidateTransfer,
		containerID string,
	) (executionplan.DormantBackingCandidate, error) {
		actual, err := compose.ExecutePostgresDormant(
			ctx,
			volumeRoot,
			started.Executor,
			assignment,
			adopted,
			containerID,
		)
		if err == nil {
			dormant = actual
		}
		return actual, err
	}
	var receipt backingchange.Receipt
	err = exchange.withPostgresCandidateSource(ctx, assignment, bound, started, effect, revision, staging,
		func(engine backupruntime.PostgresInstanceCandidateDependencies, requireSourceReleased func() error) error {
			receipt, _, err = backupruntime.VerifyDirectPostgresCandidate(
				ctx,
				assignment,
				started,
				effect,
				revision,
				volumeRoot,
				backupruntime.PostgresCandidateVerification{
					Engine: engine, DormantRuntime: observe,
					LookupDormant: func(ctx context.Context) (*agentpb.BackingChangeDormantCandidate, error) {
						return exchange.LookupBackingChangePostgresDormant(ctx, started, effect, revision)
					},
					RecordDormant: func(ctx context.Context, observed *agentpb.BackingChangeDormantCandidate) error {
						return exchange.RecordBackingChangePostgresDormant(ctx, started, effect, revision, observed)
					},
					ConfirmVerified: func(ctx context.Context, observed *agentpb.BackingChangeDormantCandidate) (int64, error) {
						if err := requireSourceReleased(); err != nil {
							return 0, err
						}
						if err := verifyDirectPostgresGeneratedFile(ctx, bound, volumeRoot); err != nil {
							return 0, err
						}
						return exchange.VerifyBackingChangePostgresCandidate(ctx, started, effect, revision, observed)
					},
				},
			)
			return err
		})
	if err != nil {
		return zero, err
	}
	return validateVerifiedPostgresCandidate(receipt, dormant)
}

func validateVerifiedPostgresCandidate(
	receipt backingchange.Receipt,
	dormant executionplan.DormantBackingCandidate,
) (verifiedPostgresCandidate, error) {
	generation, err := dormant.Generation()
	if err != nil {
		return verifiedPostgresCandidate{}, err
	}
	if receipt.Effect.Step != backingchange.VerifyCandidate || receipt.Observed != generation ||
		receipt.Proof != generation.Runtime {
		return verifiedPostgresCandidate{}, errs.New(
			errs.KindStateConflict,
			"postgres candidate observation differs from its verified receipt",
		)
	}
	return verifiedPostgresCandidate{Receipt: receipt, Dormant: dormant}, nil
}

// withPostgresCandidateSource owns the shared isolated restore adapter and
// source download lease until the caller consumes their native checkpoints.
func (exchange *nativeExchange) withPostgresCandidateSource(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	staging *backupruntime.Staging,
	run func(backupruntime.PostgresInstanceCandidateDependencies, func() error) error,
) (resultErr error) {
	if staging == nil || !workexecution.SameAssignment(bound.Attempt, started) {
		return errs.New(
			errs.KindStateConflict,
			"postgres restore requires its exact native assignment and staging owners",
		)
	}
	stages, err := instancestage.New()
	if err != nil {
		return err
	}
	defer func() {
		if err := stages.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	toolsImage := bound.Runtime.GetCompose().GetServices()[0].GetPostgresToolsImage()
	postgres, err := pginstancebackup.NewRestoreExecutor(runner.New(nil), toolsImage)
	if err != nil {
		return err
	}
	artifact := assignment.GetRestoreArtifact()
	open, err := backupruntime.NewInstanceRestoreDownloadAccess(
		started,
		bound.Plan,
		effect,
		revision,
		artifact,
		exchange,
	)
	if err != nil {
		return err
	}
	var source backupruntime.CaptureStage
	var cleanupErr error
	cleanup := func() {
		if source.Stage == nil {
			return
		}
		cleanupContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), instanceSourceCleanupTimeout)
		defer cancel()
		cleanupErr = staging.Cleanup(cleanupContext, source)
		source = backupruntime.CaptureStage{}
	}
	defer func() {
		cleanup()
		if cleanupErr != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, cleanupErr)
		}
	}()
	download := func(downloadContext context.Context) (backupartifact.DownloadInput, func(), error) {
		var err error
		source, err = staging.PrepareInstanceRestoreSource(
			downloadContext,
			started,
			bound.Plan,
			effect,
			revision,
			artifact,
		)
		if err != nil {
			return backupartifact.DownloadInput{}, nil, err
		}
		input, release, err := open(downloadContext, source.Stage)
		if err != nil {
			return backupartifact.DownloadInput{}, release, err
		}
		return input, func() {
			release()
			cleanup()
		}, nil
	}
	engine := backupruntime.PostgresInstanceCandidateDependencies{
		Stages:   stages,
		Postgres: postgres,
		Download: download,
		Lookup: func(ctx context.Context) (*agentpb.BackingChangeCandidateLaunch, error) {
			return exchange.LookupBackingChangeLaunch(ctx, started, effect, revision)
		},
		Record: func(ctx context.Context, launch *agentpb.BackingChangeCandidateLaunch) error {
			if cleanupErr != nil {
				return cleanupErr
			}
			return exchange.RecordBackingChangeLaunch(ctx, started, effect, revision, launch)
		},
		LookupRecovery: func(ctx context.Context) (*agentpb.BackingChangePostgresRecovery, error) {
			return exchange.LookupBackingChangePostgresRecovery(ctx, started, effect, revision)
		},
		RecordRecovery: func(ctx context.Context, recovery *agentpb.BackingChangePostgresRecovery) error {
			return exchange.RecordBackingChangePostgresRecovery(ctx, started, effect, revision, recovery)
		},
		LookupAccess: func(ctx context.Context, observed executionplan.PostgresRecoveryObservation) (*postgrescandidateaccess.Proof, error) {
			return exchange.postgresCandidateAccessProof(ctx, started, effect, revision, observed, nil)
		},
		ReconcileAccess: func(ctx context.Context, request pginstancebackup.RestoreCandidateRequest, launch pginstancebackup.RestoreCandidateLaunch,
			recovered pginstancebackup.RestoreCandidateEvidence, observed executionplan.PostgresRecoveryObservation) (postgrescandidateaccess.Proof, error) {
			access, err := exchange.postgresCandidateAccess(ctx, bound.Plan, started, effect, revision, observed)
			if err != nil {
				return postgrescandidateaccess.Proof{}, err
			}
			return postgres.ReconcileRestoreCandidateAccess(
				ctx,
				request,
				launch,
				recovered,
				access.review,
				access.plan,
				access.use,
			)
		},
		ReconcileLogicalAccess: func(ctx context.Context, request pginstancebackup.LogicalRestoreCandidateRequest,
			recovered pginstancebackup.LogicalRestoreCandidateResult, observed executionplan.PostgresRecoveryObservation,
		) (postgrescandidateaccess.Proof, error) {
			access, err := exchange.postgresCandidateAccess(ctx, bound.Plan, started, effect, revision, observed)
			if err != nil {
				return postgrescandidateaccess.Proof{}, err
			}
			return postgres.ReconcileLogicalRestoreCandidateAccess(
				ctx,
				request,
				recovered,
				access.scope,
				access.review,
				access.use,
			)
		},
		RecordAccess: func(ctx context.Context, observed executionplan.PostgresRecoveryObservation, proof postgrescandidateaccess.Proof) error {
			_, err := exchange.postgresCandidateAccessProof(ctx, started, effect, revision, observed, &proof)
			return err
		},
		LookupShutdown: func(ctx context.Context) (*agentpb.BackingChangePostgresShutdown, error) {
			return exchange.LookupBackingChangePostgresShutdown(ctx, started, effect, revision)
		},
		RecordShutdown: func(ctx context.Context, shutdown *agentpb.BackingChangePostgresShutdown) error {
			return exchange.RecordBackingChangePostgresShutdown(ctx, started, effect, revision, shutdown)
		},
	}
	return run(engine, func() error {
		if cleanupErr != nil {
			return cleanupErr
		}
		return staging.RequireInstanceRestoreSourceReleased(started, bound.Plan.RecoveryPoint)
	})
}
