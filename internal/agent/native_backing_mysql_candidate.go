package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupartifact"
	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// MySQLCandidateBootstrapScope limits credential delivery to the original
// VerifyCandidate effect and reviewed runtime on its authenticated Agent.
type MySQLCandidateBootstrapScope struct {
	TaskID, WorkItemID, AttemptID string
	Executor                      workexecution.Identity
	Effect                        backingchange.Effect
	GrantRevision                 int64
	RuntimeInput                  workexecution.Input
	Deadline                      time.Time
}

// MySQLCandidateBootstrapSource lends the same protected credential on
// initial boot and reconciliation. The worker consumes it only inside use.
type MySQLCandidateBootstrapSource func(context.Context, MySQLCandidateBootstrapScope, func([]byte) error) error

// PrepareDirectMySQLCandidate runs only the isolated candidate preparation.
// The returned local evidence remains under VerifyCandidate until the clean
// handoff, storage adoption, and Controller verification are complete.
func (exchange *nativeExchange) PrepareDirectMySQLCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	staging *backupruntime.Staging,
	bootstrap MySQLCandidateBootstrapSource,
) (_ backupruntime.MySQLInstanceCandidateResult, resultErr error) {
	var zero backupruntime.MySQLInstanceCandidateResult
	if ctx == nil || exchange == nil || staging == nil {
		return zero, errs.New(
			errs.KindStateConflict,
			"MySQL candidate preparation requires its scoped bootstrap and staging owners",
		)
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	effect, err := directMySQLCandidateEffect(bound, started, time.Now())
	if err != nil {
		return zero, err
	}
	if bootstrap == nil {
		bootstrap = exchange.mySQLCandidateBootstrapSource(started)
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	revision, replay, err := exchange.BackingChangeGrant(ctx, started, effect)
	if err != nil {
		return zero, err
	}
	if bound.PendingGrantRevision != 0 && (!replay || revision != bound.PendingGrantRevision) {
		return zero, invalidDirectMySQLCandidate()
	}
	stages, err := instancestage.New()
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := stages.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	candidate, err := mysqlrestorecandidate.New()
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := candidate.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	loader, err := mysqlinstancebackup.New()
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := loader.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	return exchange.prepareDirectMySQLCandidate(
		ctx,
		assignment,
		started,
		bound,
		effect,
		revision,
		staging,
		stages,
		candidate,
		loader,
		bootstrap,
	)
}

func directMySQLCandidateEffect(
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
	now time.Time,
) (backingchange.Effect, error) {
	if started.Validate() != nil || started.StartedAt == nil || started.FinishedAt != nil ||
		now.Before(*started.StartedAt) || !now.Before(started.Deadline) ||
		!workexecution.SameAssignment(bound.Attempt, started) || bound.Plan.Mode != backingchange.Direct ||
		bound.Artifact.GetArchive().
			GetFormat() !=
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 ||
		len(bound.Cutover.Receipts) != 0 || bound.Cutover.Plan != started.Input {
		return backingchange.Effect{}, invalidDirectMySQLCandidate()
	}
	initial, err := bound.Plan.NewCutover(started.Input)
	if err != nil {
		return backingchange.Effect{}, err
	}
	initial, err = initial.Begin(bound.Plan)
	if err != nil || initial.Pending == nil || initial.Pending.Step != backingchange.VerifyCandidate {
		return backingchange.Effect{}, invalidDirectMySQLCandidate()
	}
	if bound.Cutover.Pending != nil &&
		(*bound.Cutover.Pending != *initial.Pending || bound.PendingGrantRevision <= 0) ||
		bound.Cutover.Pending == nil && bound.PendingGrantRevision != 0 {
		return backingchange.Effect{}, invalidDirectMySQLCandidate()
	}
	return *initial.Pending, nil
}

func (exchange *nativeExchange) prepareDirectMySQLCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	bound executionplan.BoundBackingChange,
	effect backingchange.Effect,
	revision int64,
	staging *backupruntime.Staging,
	stages *instancestage.Manager,
	candidate *mysqlrestorecandidate.Executor,
	loader *mysqlinstancebackup.Executor,
	bootstrap MySQLCandidateBootstrapSource,
) (_ backupruntime.MySQLInstanceCandidateResult, resultErr error) {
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
		return backupruntime.MySQLInstanceCandidateResult{}, err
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
	scope := MySQLCandidateBootstrapScope{
		TaskID: started.TaskID, WorkItemID: started.WorkItemID, AttemptID: started.ID, Executor: started.Executor,
		Effect: effect, GrantRevision: revision, RuntimeInput: bound.Plan.CandidateInput, Deadline: started.Deadline,
	}
	return backupruntime.RestoreMySQLInstanceCandidate(
		ctx,
		assignment,
		started,
		effect,
		revision,
		backupruntime.MySQLInstanceCandidateDependencies{
			Stages: stages, Candidate: candidate, Loader: loader, Download: download,
			UseBootstrap: func(ctx context.Context, use func([]byte) error) error {
				if cleanupErr != nil {
					return cleanupErr
				}
				if err := staging.RequireInstanceRestoreSourceReleased(started, bound.Plan.RecoveryPoint); err != nil {
					return err
				}
				return bootstrap(ctx, scope, use)
			},
			Lookup: func(ctx context.Context) (*agentpb.BackingChangeCandidateLaunch, error) {
				return exchange.LookupBackingChangeLaunch(ctx, started, effect, revision)
			},
			Record: func(ctx context.Context, launch *agentpb.BackingChangeCandidateLaunch) error {
				return exchange.RecordBackingChangeLaunch(ctx, started, effect, revision, launch)
			},
			LookupLoader: func(ctx context.Context) (*executionplan.MySQLLoaderObservation, error) {
				return exchange.LookupBackingChangeMySQLLoader(ctx, started, effect, revision)
			},
			RecordLoader: func(ctx context.Context, observation executionplan.MySQLLoaderObservation) error {
				return exchange.RecordBackingChangeMySQLLoader(ctx, started, effect, revision, observation)
			},
		},
	)
}

func invalidDirectMySQLCandidate() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL candidate preparation requires its exact started Direct VerifyCandidate assignment",
	)
}
