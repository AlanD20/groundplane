package backupruntime

import (
	"context"
	"encoding/hex"
	"runtime"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupartifact"
	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type MySQLInstanceCandidateDependencies struct {
	Stages    *instancestage.Manager
	Candidate *mysqlrestorecandidate.Executor
	Loader    *mysqlinstancebackup.Executor
	Download  func(context.Context) (backupartifact.DownloadInput, func(), error)
	// UseBootstrap supplies the same protected, attempt-owned credential on
	// preparation and replay. The callback may expose it only to the engine.
	UseBootstrap func(context.Context, func([]byte) error) error
	Lookup       func(context.Context) (*agentpb.BackingChangeCandidateLaunch, error)
	Record       func(context.Context, *agentpb.BackingChangeCandidateLaunch) error
	LookupLoader func(context.Context) (*executionplan.MySQLLoaderObservation, error)
	RecordLoader func(context.Context, executionplan.MySQLLoaderObservation) error
}

type MySQLInstanceCandidateResult struct {
	Request  mysqlrestorecandidate.Request
	Launch   mysqlrestorecandidate.Launch
	Restored mysqlrestorecandidate.RestoredEvidence
}

type mysqlCandidatePlan struct {
	bound     executionplan.BoundBackingChange
	started   workexecution.Attempt
	request   mysqlrestorecandidate.Request
	tool      mysql84protocol.RestoreToolPin
	spec      instancestage.Spec
	archive   *backupartifact.RestoreAuthority
	selection backupartifact.InstanceRestoreSelection
}

// RestoreMySQLInstanceCandidate prepares or reconciles one isolated MySQL
// instance under the authenticated VerifyCandidate grant. The caller retains
// the stage and stopped loader until the later shutdown and storage handoff.
func RestoreMySQLInstanceCandidate(
	ctx context.Context, assignment *agentpb.BackingChangeAssignment, started workexecution.Attempt,
	effect backingchange.Effect, revision int64, dependencies MySQLInstanceCandidateDependencies,
) (MySQLInstanceCandidateResult, error) {
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, started.Executor)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	if ctx == nil || !workexecution.SameAssignment(bound.Attempt, started) || dependencies.Stages == nil ||
		dependencies.Candidate == nil || dependencies.Loader == nil || dependencies.UseBootstrap == nil ||
		dependencies.Lookup == nil || dependencies.LookupLoader == nil {
		return MySQLInstanceCandidateResult{}, invalidMySQLInstanceCandidate()
	}
	if err := validateMySQLInstanceCandidateGrant(bound.Plan, started, effect, revision, time.Now()); err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	plan, err := openMySQLInstanceCandidatePlan(bound, assignment, started)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	previous, err := dependencies.Lookup(ctx)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	if previous == nil {
		// The Controller will only look up a loader after the boot launch
		// is durable. A fresh candidate therefore cannot have a loader.
		if dependencies.Record == nil || dependencies.RecordLoader == nil || dependencies.Download == nil {
			return MySQLInstanceCandidateResult{}, invalidMySQLInstanceCandidate()
		}
		return prepareMySQLInstanceCandidate(ctx, plan, dependencies)
	}
	launch, err := openMySQLInstanceCandidateLaunch(previous, plan.request)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	observation, err := dependencies.LookupLoader(ctx)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	var retained *mysqlInstanceLoaderCheckpoint
	if observation != nil {
		checkpoint, err := plan.openLoaderCheckpoint(launch, *observation)
		if err != nil {
			return MySQLInstanceCandidateResult{}, err
		}
		retained = &checkpoint
	}
	return resumeMySQLInstanceCandidate(ctx, plan, launch, retained, dependencies)
}

func validateMySQLInstanceCandidateGrant(
	plan backingchange.Plan,
	attempt workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	now time.Time,
) error {
	if plan.Operation != backingchange.RestoreInstance || revision <= 0 ||
		attempt.Executor.Executor != workexecution.Agent || attempt.Validate() != nil ||
		attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		now.Before(*attempt.StartedAt) || !now.Before(attempt.Deadline) {
		return invalidMySQLInstanceCandidate()
	}
	cutover, err := plan.NewCutover(attempt.Input)
	if err != nil {
		return err
	}
	pending, err := cutover.Begin(plan)
	if err != nil {
		return err
	}
	if pending.Pending == nil || pending.Pending.Step != backingchange.VerifyCandidate || *pending.Pending != effect {
		return invalidMySQLInstanceCandidate()
	}
	return nil
}

func openMySQLInstanceCandidatePlan(bound executionplan.BoundBackingChange, assignment *agentpb.BackingChangeAssignment,
	attempt workexecution.Attempt,
) (mysqlCandidatePlan, error) {
	plan, candidate := bound.Plan, bound.Runtime
	if !backingcatalog.ValidImage("mysql", "8.4", candidate.GetImageReference()) {
		return mysqlCandidatePlan{}, invalidMySQLInstanceCandidate()
	}
	tool, err := mySQLRestoreToolForAgent(candidate, attempt.Executor, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		return mysqlCandidatePlan{}, err
	}
	authority, err := openInstanceRestoreArchiveAuthority(plan, assignment.GetRestoreArtifact())
	if err != nil {
		return mysqlCandidatePlan{}, err
	}
	selection, ok := authority.InstanceSelection()
	if !ok ||
		selection.Archive.GetFormat() != agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 {
		return mysqlCandidatePlan{}, invalidMySQLInstanceCandidate()
	}
	request := mysqlrestorecandidate.Request{
		TaskID: attempt.TaskID, AttemptID: attempt.ID, PointID: selection.PointID, ServiceID: plan.Service,
		ImageReference: candidate.GetImageReference(), ImageID: instanceImageID(candidate.GetLocalImageIdSha256()),
		ExpectedCatalogInventorySHA256: hex.EncodeToString(selection.Archive.GetCatalogInventorySha256()),
	}
	return mysqlCandidatePlan{
		bound: bound, started: attempt,
		request: request, tool: tool,
		spec:    instancestage.Spec{TaskID: attempt.TaskID, AttemptID: attempt.ID, Engine: instancestage.MySQL},
		archive: authority, selection: selection,
	}, nil
}

func mySQLRestoreToolForAgent(
	candidate *agentpb.BackingInstanceRuntime,
	executor workexecution.Identity,
	operatingSystem, architecture string,
) (mysql84protocol.RestoreToolPin, error) {
	pin, err := executionplan.DecodeBackingInstanceMySQLTool(candidate.GetMysqlRestoreTool())
	if err != nil || executor.Executor != workexecution.Agent || operatingSystem != "linux" ||
		pin.HostID != executor.HostID || pin.Image.Architecture != architecture {
		return mysql84protocol.RestoreToolPin{}, errs.New(
			errs.KindStateConflict,
			"MySQL candidate Shell tool differs from the assigned Host or platform",
		)
	}
	return pin, nil
}

func invalidMySQLInstanceCandidate() error {
	return errs.New(errs.KindStateConflict, "MySQL candidate differs from its granted instance Restore")
}
