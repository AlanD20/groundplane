package controllerlocalstore

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	// "GPCS" identifies this database independently of other local SQLite files.
	applicationID = 0x47504353
	schemaVersion = 1
)

var historySchema = []string{
	`CREATE TABLE operator_chat_conversations (
		owner TEXT NOT NULL,
		id TEXT NOT NULL,
		connection_id TEXT NOT NULL,
		model TEXT NOT NULL,
		title TEXT NOT NULL,
		created_at INTEGER NOT NULL,
		updated_at INTEGER NOT NULL,
		PRIMARY KEY (owner, id)
	) WITHOUT ROWID`,
	`CREATE INDEX operator_chat_activity ON operator_chat_conversations (owner, updated_at DESC, id)`,
	`CREATE TABLE operator_chat_messages (
		sequence INTEGER PRIMARY KEY,
		owner TEXT NOT NULL,
		conversation_id TEXT NOT NULL,
		message_key TEXT NOT NULL,
		role TEXT NOT NULL CHECK (role IN ('user', 'assistant')),
		text TEXT NOT NULL,
		created_at INTEGER NOT NULL,
		UNIQUE (owner, conversation_id, message_key),
		FOREIGN KEY (owner, conversation_id) REFERENCES operator_chat_conversations (owner, id) ON DELETE CASCADE
	)`,
	`CREATE INDEX operator_chat_message_order ON operator_chat_messages (owner, conversation_id, sequence)`,
	`CREATE INDEX operator_chat_user_message ON operator_chat_messages (owner, conversation_id)
		WHERE role = 'user'`,
}

var taskCandidateSchema = []string{
	`CREATE TABLE IF NOT EXISTS operator_chat_task_candidates (
		owner TEXT NOT NULL,
		conversation_id TEXT NOT NULL,
		approval_id TEXT NOT NULL,
		task_id TEXT NOT NULL,
		tool TEXT NOT NULL,
		target_id TEXT NOT NULL,
		action TEXT NOT NULL,
		tenant_id TEXT NOT NULL,
		project_id TEXT NOT NULL,
		environment_id TEXT NOT NULL,
		created_at INTEGER NOT NULL,
		PRIMARY KEY (owner, conversation_id, approval_id),
		FOREIGN KEY (owner, conversation_id) REFERENCES operator_chat_conversations (owner, id) ON DELETE CASCADE
	) WITHOUT ROWID`,
	`CREATE INDEX IF NOT EXISTS operator_chat_task_candidate_order ON operator_chat_task_candidates
		(owner, conversation_id, created_at, approval_id)`,
}

// Keep the v1 message table readable by older Controllers after rollback.
const taskAttachmentSchema = `CREATE TABLE IF NOT EXISTS operator_chat_task_attachments (
	message_sequence INTEGER PRIMARY KEY,
	task_id TEXT NOT NULL,
	FOREIGN KEY (message_sequence) REFERENCES operator_chat_messages (sequence) ON DELETE CASCADE
)`

// The receipt extension leaves the v1 conversation and message tables intact,
// so the previous Controller can reopen the same database after rollback.
func migrate(ctx context.Context, database *sql.DB) error {
	tx, err := database.BeginTx(ctx, nil)
	if err != nil {
		return storageError(err)
	}
	defer func() { _ = tx.Rollback() }()
	var id, version int
	if err := tx.QueryRowContext(ctx, `PRAGMA application_id`).Scan(&id); err != nil {
		return storageError(err)
	}
	if err := tx.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return storageError(err)
	}
	switch {
	case id == 0 && version == 0:
		var existingObjects int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_schema`).Scan(&existingObjects); err != nil {
			return storageError(err)
		}
		if existingObjects != 0 {
			return errs.New(
				errs.KindStorageUnavailable,
				"Controller-local database path contains an unrelated database",
			)
		}
		for _, statement := range historySchema {
			if _, err := tx.ExecContext(ctx, statement); err != nil {
				return storageError(err)
			}
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA application_id = %d`, applicationID)); err != nil {
			return storageError(err)
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d`, schemaVersion)); err != nil {
			return storageError(err)
		}
	case id == applicationID && version == schemaVersion:
	default:
		return errs.New(errs.KindStorageUnavailable, "Controller-local database schema is unsupported")
	}
	for _, statement := range taskCandidateSchema {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return storageError(err)
		}
	}
	if _, err := tx.ExecContext(ctx, taskAttachmentSchema); err != nil {
		return storageError(err)
	}
	if err := tx.Commit(); err != nil {
		return storageError(err)
	}
	return nil
}
