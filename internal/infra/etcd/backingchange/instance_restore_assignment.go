package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// AssignInstanceRestore rebuilds the reviewed assignment at its fixed
// revision. The widened storage lane remains scoped to Direct PostgreSQL.
func (repository *Repository) AssignInstanceRestore(ctx context.Context, request workqueue.Assignment,
) (workexecution.Attempt, keyvalue.TransactionResult, error) {
	var attempt workexecution.Attempt
	var result keyvalue.TransactionResult
	if request.Task.Task.Action != workexecution.ActionRestore || request.Direction != workexecution.Forward ||
		request.DecisionOnly || request.Executor.Record.Identity.Executor != workexecution.Agent {
		return attempt, result, conflict("assignment is outside Backing Service restore")
	}
	view := workqueue.View{Task: request.Task, Item: request.Item, ReadRevision: request.ReadRevision}
	authority, restore, err := repository.readUnassignedAuthority(ctx, view, true)
	if err != nil {
		return attempt, result, err
	}
	if restore.operation == change.ReplaceWithDatabase && !request.Executor.Record.BackingPostgresLogicalInterruption {
		return attempt, result, errs.New(errs.KindAgentReadinessChanged,
			"The assigned Agent does not support PostgreSQL database replacement and recovery")
	}
	if restore.mode == change.Managed && !request.Executor.Record.BackingPostgresManaged {
		return attempt, result, errs.New(
			errs.KindAgentReadinessChanged,
			"The assigned Agent does not support Managed PostgreSQL restore",
		)
	}
	assignment, attempt, err := workqueue.PrepareAssignment(request)
	if err != nil {
		return attempt, result, err
	}
	defer keyvalue.ClearMutationValues(assignment.Mutations)
	joined, err := workqueue.JoinChanges(assignment, authority)
	if err != nil {
		return attempt, result, err
	}
	if restore.mode == change.Managed ||
		restore.format == agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 {
		result, err = repository.work.Commit(ctx, joined)
		return attempt, result, err
	}
	if restore.mode != change.Direct ||
		restore.operation != change.ReplaceWithDatabase &&
			restore.format != agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 {
		return attempt, result, conflict("assignment is outside the available Direct restore archive formats")
	}
	store, ok := repository.store.(workqueue.DirectPostgresRestoreStore)
	if !ok {
		return attempt, result, errs.New(
			errs.KindInternal,
			"Direct PostgreSQL restore assignment storage is unavailable",
		)
	}
	result, err = store.TransactDirectPostgresRestore(ctx, joined.Conditions, joined.Mutations)
	return attempt, result, err
}
