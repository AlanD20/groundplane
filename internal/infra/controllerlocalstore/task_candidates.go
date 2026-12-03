package controllerlocalstore

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchathistory"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/oklog/ulid/v2"
)

const taskCandidateColumns = "approval_id, task_id, tool, target_id, action, tenant_id, project_id, environment_id, created_at"

var _ operatorchathistory.TaskCandidateStore = (*Store)(nil)

func (store *Store) RecordTaskCandidate(
	ctx context.Context,
	owner, chat string,
	candidate operatorchathistory.TaskCandidate,
) error {
	if !validTaskCandidateScope(owner, chat) || !validTaskCandidate(candidate) {
		return errs.New(errs.KindValidationFailed, "saved Task candidate is invalid")
	}
	tx, err := store.database.BeginTx(ctx, nil)
	if err != nil {
		return storageError(err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(
		ctx,
		`
		INSERT INTO operator_chat_task_candidates (owner, conversation_id, `+taskCandidateColumns+`)
		SELECT owner, id, ?, ?, ?, ?, ?, ?, ?, ?, ?
		FROM operator_chat_conversations WHERE owner = ? AND id = ?
		ON CONFLICT (owner, conversation_id, approval_id) DO NOTHING`,
		candidate.ApprovalID,
		candidate.TaskID,
		candidate.Tool,
		candidate.TargetID,
		candidate.Action,
		candidate.Scope.TenantID,
		candidate.Scope.ProjectID,
		candidate.Scope.EnvironmentID,
		candidate.CreatedAt.UnixNano(),
		owner,
		chat,
	)
	if err != nil {
		return storageError(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return storageError(err)
	}
	if count == 0 {
		saved, err := scanTaskCandidate(tx.QueryRowContext(ctx, selectTaskCandidate, owner, chat, candidate.ApprovalID))
		if err != nil {
			return lookupError(err)
		}
		candidate.CreatedAt = candidate.CreatedAt.UTC()
		if saved != candidate {
			return errs.New(errs.KindStateConflict, "approval already has a different saved Task candidate")
		}
		return nil
	}
	if err := tx.Commit(); err != nil {
		return storageError(err)
	}
	return nil
}

const selectTaskCandidate = `SELECT ` + taskCandidateColumns + ` FROM operator_chat_task_candidates
	WHERE owner = ? AND conversation_id = ? AND approval_id = ?`

func (store *Store) FindTaskCandidate(
	ctx context.Context,
	owner, chat, approval string,
) (operatorchathistory.TaskCandidate, bool, error) {
	if !validTaskCandidateScope(owner, chat) || !validApprovalID(approval) {
		return operatorchathistory.TaskCandidate{}, false, errs.New(
			errs.KindValidationFailed,
			"saved Task candidate identity is invalid",
		)
	}
	candidate, err := scanTaskCandidate(store.database.QueryRowContext(ctx, selectTaskCandidate, owner, chat, approval))
	if errors.Is(err, sql.ErrNoRows) {
		return operatorchathistory.TaskCandidate{}, false, nil
	}
	if err != nil {
		return operatorchathistory.TaskCandidate{}, false, storageError(err)
	}
	return candidate, true, nil
}

func (store *Store) ListTaskCandidates(
	ctx context.Context,
	owner, chat string,
) ([]operatorchathistory.TaskCandidate, error) {
	if !validTaskCandidateScope(owner, chat) {
		return nil, errs.New(errs.KindValidationFailed, "saved Task candidate scope is invalid")
	}
	rows, err := store.database.QueryContext(ctx, `
		SELECT `+taskCandidateColumns+` FROM (
			SELECT `+taskCandidateColumns+` FROM operator_chat_task_candidates
			WHERE owner = ? AND conversation_id = ? ORDER BY created_at DESC, approval_id DESC LIMIT ?
		) ORDER BY created_at, approval_id`, owner, chat, operatorchathistory.MaxTaskCandidates)
	if err != nil {
		return nil, storageError(err)
	}
	defer func() { _ = rows.Close() }()
	candidates := make([]operatorchathistory.TaskCandidate, 0)
	for rows.Next() {
		candidate, err := scanTaskCandidate(rows)
		if err != nil {
			return nil, storageError(err)
		}
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, storageError(err)
	}
	return candidates, nil
}

func scanTaskCandidate(row interface{ Scan(...any) error }) (operatorchathistory.TaskCandidate, error) {
	var candidate operatorchathistory.TaskCandidate
	var created int64
	if err := row.Scan(&candidate.ApprovalID, &candidate.TaskID, &candidate.Tool, &candidate.TargetID,
		&candidate.Action, &candidate.Scope.TenantID, &candidate.Scope.ProjectID, &candidate.Scope.EnvironmentID, &created); err != nil {
		return operatorchathistory.TaskCandidate{}, err
	}
	candidate.CreatedAt = time.Unix(0, created).UTC()
	return candidate, nil
}

func validTaskCandidateScope(owner, chat string) bool {
	return owner != "" && len(owner) <= 256 && utf8.ValidString(owner) &&
		chat != "" && len(chat) <= 256 && utf8.ValidString(chat)
}

func validApprovalID(value string) bool {
	_, err := ulid.ParseStrict(value)
	return err == nil && value == strings.ToUpper(value)
}

func validTaskCandidate(candidate operatorchathistory.TaskCandidate) bool {
	if !validApprovalID(candidate.ApprovalID) || ids.Validate(ids.KindTask, candidate.TaskID) != nil ||
		candidate.Scope.Validate() != nil || !validTimestamp(candidate.CreatedAt) ||
		operatorchathistory.NativeAction(candidate.Tool) != candidate.Action {
		return false
	}
	switch candidate.Action {
	case workexecution.ActionApply:
		return candidate.TargetID == candidate.Scope.EnvironmentID && candidate.TargetID != ""
	case workexecution.ActionDeploy, workexecution.ActionRollback, workexecution.ActionMove:
		return candidate.Scope.EnvironmentID != "" && ids.Validate(ids.KindService, candidate.TargetID) == nil
	case workexecution.ActionActivate:
		return candidate.Scope == (workexecution.Scope{}) &&
			ids.Validate(ids.KindComponent, candidate.TargetID) == nil
	default:
		return false
	}
}
