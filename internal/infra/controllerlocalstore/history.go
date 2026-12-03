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
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	conversationColumns = "id, owner, connection_id, model, title, created_at, updated_at"
	maxTitleCharacters  = 80
	maxMessageKeyBytes  = 256
)

func (store *Store) Create(ctx context.Context, conversation operatorchathistory.Conversation) error {
	validIdentity := conversation.Owner != "" && conversation.ID != "" &&
		conversation.ConnectionID != "" && conversation.Model != ""
	validDates := validTimestamp(conversation.CreatedAt) && validTimestamp(conversation.UpdatedAt) &&
		!conversation.UpdatedAt.Before(conversation.CreatedAt)
	if !validIdentity || !validDates || !utf8.ValidString(conversation.Title) {
		return errs.New(errs.KindValidationFailed, "saved conversation is invalid")
	}
	result, err := store.database.ExecContext(ctx, `
		INSERT INTO operator_chat_conversations (`+conversationColumns+`)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (owner, id) DO NOTHING`,
		conversation.ID, conversation.Owner, conversation.ConnectionID, conversation.Model,
		displayTitle(conversation.Title), conversation.CreatedAt.UnixNano(), conversation.UpdatedAt.UnixNano())
	if err != nil {
		return storageError(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return storageError(err)
	}
	if count == 0 {
		return errs.New(errs.KindStateConflict, "saved conversation already exists")
	}
	return nil
}

func (store *Store) List(
	ctx context.Context,
	owner string,
	offset, limit int,
) ([]operatorchathistory.Conversation, error) {
	if owner == "" || offset < 0 || limit < 1 || limit > operatorchathistory.MaxListLimit {
		return nil, errs.New(errs.KindValidationFailed, "saved conversations page is invalid")
	}
	rows, err := store.database.QueryContext(ctx, `
		SELECT `+conversationColumns+` FROM operator_chat_conversations
		WHERE owner = ? ORDER BY updated_at DESC, id LIMIT ? OFFSET ?`, owner, limit, offset)
	if err != nil {
		return nil, storageError(err)
	}
	defer func() { _ = rows.Close() }()
	items := make([]operatorchathistory.Conversation, 0, limit)
	for rows.Next() {
		item, err := scanConversation(rows)
		if err != nil {
			return nil, storageError(err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, storageError(err)
	}
	return items, nil
}

func (store *Store) Load(
	ctx context.Context,
	owner, id string,
) (operatorchathistory.Conversation, []operatorchathistory.Message, error) {
	tx, err := store.database.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return operatorchathistory.Conversation{}, nil, storageError(err)
	}
	defer func() { _ = tx.Rollback() }()
	conversation, err := scanConversation(tx.QueryRowContext(ctx, `
		SELECT `+conversationColumns+` FROM operator_chat_conversations WHERE owner = ? AND id = ?`, owner, id))
	if err != nil {
		return operatorchathistory.Conversation{}, nil, lookupError(err)
	}
	messages, err := loadMessages(ctx, tx, owner, id)
	if err != nil {
		return operatorchathistory.Conversation{}, nil, err
	}
	return conversation, messages, nil
}

func loadMessages(ctx context.Context, tx *sql.Tx, owner, id string) ([]operatorchathistory.Message, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT message_key, role, text, created_at, coalesce(task_id, '') FROM (
			SELECT sequence, message_key, role, text, created_at
			  FROM operator_chat_messages
			  WHERE owner = ? AND conversation_id = ?
			  ORDER BY sequence DESC LIMIT ?
		) AS message LEFT JOIN operator_chat_task_attachments AS attachment
		ON attachment.message_sequence = message.sequence
		ORDER BY sequence`, owner, id, operatorchathistory.MaxMessages)
	if err != nil {
		return nil, storageError(err)
	}
	defer func() { _ = rows.Close() }()
	messages := make([]operatorchathistory.Message, 0)
	for rows.Next() {
		var message operatorchathistory.Message
		var created int64
		if err := rows.Scan(&message.Key, &message.Role, &message.Text, &created, &message.TaskID); err != nil {
			return nil, storageError(err)
		}
		message.CreatedAt = time.Unix(0, created).UTC()
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, storageError(err)
	}
	return messages, nil
}

func (store *Store) Append(ctx context.Context, owner, id string, message operatorchathistory.Message) (bool, error) {
	if message.Key == "" || len(message.Key) > maxMessageKeyBytes || !utf8.ValidString(message.Key) ||
		(message.Role != "user" && message.Role != "assistant") || !utf8.ValidString(message.Text) ||
		!validTimestamp(message.CreatedAt) ||
		(message.TaskID != "" && (message.Role != "user" || ids.Validate(ids.KindTask, message.TaskID) != nil)) {
		return false, errs.New(errs.KindValidationFailed, "saved conversation message is invalid")
	}
	tx, err := store.database.BeginTx(ctx, nil)
	if err != nil {
		return false, storageError(err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `
		INSERT INTO operator_chat_messages (owner, conversation_id, message_key, role, text, created_at)
		SELECT owner, id, ?, ?, ?, ? FROM operator_chat_conversations WHERE owner = ? AND id = ?
		ON CONFLICT (owner, conversation_id, message_key) DO NOTHING`,
		message.Key, message.Role, message.Text, message.CreatedAt.UnixNano(), owner, id)
	if err != nil {
		return false, storageError(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return false, storageError(err)
	}
	if count == 0 {
		return false, validateReplay(ctx, tx, owner, id, message)
	}
	if message.TaskID != "" {
		sequence, err := result.LastInsertId()
		if err != nil {
			return false, storageError(err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO operator_chat_task_attachments (message_sequence, task_id) VALUES (?, ?)`,
			sequence, message.TaskID); err != nil {
			return false, storageError(err)
		}
	}
	var title string
	if message.Role == "user" {
		title = displayTitle(message.Text)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE operator_chat_conversations SET
			updated_at = max(updated_at, ?),
			title = CASE WHEN ? = 'user' AND NOT EXISTS (
				SELECT 1 FROM operator_chat_messages
				WHERE owner = ? AND conversation_id = ? AND role = 'user' AND message_key <> ?
			) THEN ? ELSE title END
		WHERE owner = ? AND id = ?`, message.CreatedAt.UnixNano(), message.Role, owner, id,
		message.Key, title, owner, id); err != nil {
		return false, storageError(err)
	}
	if err := tx.Commit(); err != nil {
		return false, storageError(err)
	}
	return true, nil
}

func validateReplay(ctx context.Context, tx *sql.Tx, owner, id string, message operatorchathistory.Message) error {
	var role, text, taskID string
	if err := tx.QueryRowContext(ctx, `
		SELECT role, text, coalesce(task_id, '') FROM operator_chat_messages AS message
		LEFT JOIN operator_chat_task_attachments AS attachment ON attachment.message_sequence = message.sequence
		WHERE owner = ? AND conversation_id = ? AND message_key = ?`,
		owner, id, message.Key).Scan(&role, &text, &taskID); err != nil {
		return lookupError(err)
	}
	if role != message.Role || text != message.Text || taskID != message.TaskID {
		return errs.New(errs.KindStateConflict, "saved message key was already used for different content")
	}
	return nil
}

func (store *Store) Delete(ctx context.Context, owner, id string) error {
	result, err := store.database.ExecContext(ctx, `
		DELETE FROM operator_chat_conversations WHERE owner = ? AND id = ?`, owner, id)
	if err != nil {
		return storageError(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return storageError(err)
	}
	if count == 0 {
		return lookupError(sql.ErrNoRows)
	}
	return nil
}

func scanConversation(row interface{ Scan(...any) error }) (operatorchathistory.Conversation, error) {
	var conversation operatorchathistory.Conversation
	var created, updated int64
	if err := row.Scan(&conversation.ID, &conversation.Owner, &conversation.ConnectionID, &conversation.Model,
		&conversation.Title, &created, &updated); err != nil {
		return operatorchathistory.Conversation{}, err
	}
	conversation.CreatedAt = time.Unix(0, created).UTC()
	conversation.UpdatedAt = time.Unix(0, updated).UTC()
	return conversation, nil
}

func lookupError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return errs.New(errs.KindRequestNotFound, "saved conversation was not found")
	}
	return storageError(err)
}

func displayTitle(text string) string {
	characters := []rune(strings.Join(strings.Fields(text), " "))
	return string(characters[:min(maxTitleCharacters, len(characters))])
}

func validTimestamp(value time.Time) bool {
	return !value.IsZero() && time.Unix(0, value.UnixNano()).Equal(value)
}
