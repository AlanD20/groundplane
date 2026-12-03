package controllerlocalstore

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchathistory"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestTaskCandidatesMigrateAndRemainOwnerScoped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller.sqlite")
	seedVersionOneHistory(t, path)
	store := openTestStore(t, path)
	ctx := t.Context()
	conversation, messages, err := store.Load(ctx, "alice", "chat")
	if err != nil || conversation.Title != "Keep this conversation" || len(messages) != 1 ||
		messages[0].Text != "Keep this conversation" {
		t.Fatalf("original history after migration: %+v %+v %v", conversation, messages, err)
	}
	mode, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if mode.Mode().Perm() != 0o600 {
		t.Fatalf("migrated database mode = %v", mode.Mode())
	}

	first := taskCandidate(1)
	if err := store.RecordTaskCandidate(ctx, "alice", "chat", first); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordTaskCandidate(ctx, "alice", "chat", first); err != nil {
		t.Fatal(err)
	}
	changed := first
	changed.TaskID = taskCandidate(2).TaskID
	requireKind(t, store.RecordTaskCandidate(ctx, "alice", "chat", changed), errs.KindStateConflict)
	requireKind(t, store.RecordTaskCandidate(ctx, "bob", "chat", first), errs.KindRequestNotFound)
	saveConversation(t, store, "bob", "chat")
	if _, found, err := store.FindTaskCandidate(ctx, "bob", "chat", first.ApprovalID); found || err != nil {
		t.Fatalf("cross-owner lookup: found=%t err=%v", found, err)
	}
	if rows, err := store.ListTaskCandidates(ctx, "bob", "chat"); len(rows) != 0 || err != nil {
		t.Fatalf("cross-owner listing: %+v %v", rows, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	writeVersionOneHistory(t, path)
	store = openTestStore(t, path)
	_, messages, err = store.Load(ctx, "alice", "chat")
	if err != nil || len(messages) != 2 || messages[1].Text != "Written after rollback" {
		t.Fatalf("history after upgrading again: %+v %v", messages, err)
	}
	if saved, found, err := store.FindTaskCandidate(ctx, "alice", "chat", first.ApprovalID); !found || saved != first ||
		err != nil {
		t.Fatalf("reopened candidate: %+v found=%t err=%v", saved, found, err)
	}
	if err := store.Delete(ctx, "alice", "chat"); err != nil {
		t.Fatal(err)
	}
	requireKind(t, store.RecordTaskCandidate(ctx, "alice", "chat", first), errs.KindRequestNotFound)
	saveConversation(t, store, "alice", "chat")
	if rows, err := store.ListTaskCandidates(ctx, "alice", "chat"); len(rows) != 0 || err != nil {
		t.Fatalf("deleted conversation retained candidates: %+v %v", rows, err)
	}
}

func TestTaskCandidatesListLatestInChronologicalOrder(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "controller.sqlite"))
	saveConversation(t, store, "alice", "chat")
	maximum := operatorchathistory.MaxTaskCandidates
	for index := maximum + 1; index >= 0; index-- {
		if err := store.RecordTaskCandidate(t.Context(), "alice", "chat", taskCandidate(index)); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := store.ListTaskCandidates(t.Context(), "alice", "chat")
	if err != nil || len(rows) != maximum {
		t.Fatalf("expected latest %d candidates, got %d: %v", maximum, len(rows), err)
	}
	for index, saved := range rows {
		if saved != taskCandidate(index+2) {
			t.Fatalf("candidate %d is out of order: %+v", index, saved)
		}
	}
	if _, found, err := store.FindTaskCandidate(t.Context(), "alice", "chat", taskCandidate(0).ApprovalID); !found ||
		err != nil {
		t.Fatalf("bound transcript read discarded a candidate: found=%t err=%v", found, err)
	}
}

func writeVersionOneHistory(t *testing.T, path string) {
	t.Helper()
	ctx := t.Context()
	database, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close() }()
	var id, version int
	if err := database.QueryRowContext(ctx, `PRAGMA application_id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if err := database.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if id != applicationID || version != 1 {
		t.Fatalf("database would be rejected by the v1 Controller: application ID=%d, version=%d", id, version)
	}
	var message string
	if err := database.QueryRowContext(ctx, `
		SELECT text FROM operator_chat_messages WHERE owner = 'alice' AND conversation_id = 'chat'
		ORDER BY sequence`).Scan(&message); err != nil || message != "Keep this conversation" {
		t.Fatalf("v1 history read: %q %v", message, err)
	}
	if _, err := database.ExecContext(ctx, `
		INSERT INTO operator_chat_messages (owner, conversation_id, message_key, role, text, created_at)
		VALUES ('alice', 'chat', 'user:after-rollback', 'user', 'Written after rollback', ?)`,
		baseTime.Add(time.Second).UnixNano()); err != nil {
		t.Fatal(err)
	}
}

func seedVersionOneHistory(t *testing.T, path string) {
	t.Helper()
	ctx := t.Context()
	database, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close() }()
	for _, statement := range historySchema {
		if _, err := database.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := database.ExecContext(ctx, fmt.Sprintf(`PRAGMA application_id = %d`, applicationID)); err != nil {
		t.Fatal(err)
	}
	if _, err := database.ExecContext(ctx, `PRAGMA user_version = 1`); err != nil {
		t.Fatal(err)
	}
	legacy := &Store{database: database}
	saveConversation(t, legacy, "alice", "chat")
	_, err = database.ExecContext(ctx, `
		INSERT INTO operator_chat_messages (owner, conversation_id, message_key, role, text, created_at)
		VALUES ('alice', 'chat', 'user:in-v1', 'user', 'Keep this conversation', ?)`, baseTime.UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.ExecContext(ctx, `
		UPDATE operator_chat_conversations SET title = 'Keep this conversation' WHERE owner = 'alice' AND id = 'chat'`); err != nil {
		t.Fatal(err)
	}
}

func taskCandidate(index int) operatorchathistory.TaskCandidate {
	created := baseTime.Add(time.Duration(index) * time.Second)
	return operatorchathistory.TaskCandidate{
		ApprovalID: strings.TrimPrefix(ids.NewAt(ids.KindTask, created, 10), "task_"),
		TaskID:     ids.NewAt(ids.KindTask, created, 20),
		Tool:       "deploy_service",
		TargetID:   ids.NewAt(ids.KindService, baseTime, 30),
		Action:     workexecution.ActionDeploy,
		Scope: workexecution.Scope{
			TenantID:      ids.NewAt(ids.KindTenant, baseTime, 40),
			ProjectID:     ids.NewAt(ids.KindProject, baseTime, 50),
			EnvironmentID: ids.NewAt(ids.KindEnvironment, baseTime, 60),
		},
		CreatedAt: created,
	}
}
