package controllerlocalstore

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/operatorchathistory"
	"github.com/AlanD20/groundplane/pkg/errs"
)

var baseTime = time.Date(2026, 12, 3, 10, 20, 30, 456, time.UTC)

// The same ID can occur in two browser scopes. Neither a reopen nor a
// transcript mutation may change which owner can see their messages.
func TestHistoryPersistsWithinOwnerAcrossReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "local", "controller.sqlite")
	store := openTestStore(t, path)
	alice := saveConversation(t, store, "alice", "shared-id")
	saveConversation(t, store, "bob", "shared-id")
	message := operatorchathistory.Message{
		Key:       "user:1",
		Role:      "user",
		Text:      "Alice's chat",
		CreatedAt: baseTime.Add(time.Second),
	}
	if inserted, err := store.Append(ctx, alice.Owner, alice.ID, message); err != nil || !inserted {
		t.Fatalf("append = %v, %v", inserted, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openTestStore(t, path)
	saved, messages, err := store.Load(ctx, "alice", alice.ID)
	if err != nil || len(messages) != 1 || messages[0] != message || saved.Owner != alice.Owner ||
		saved.ID != alice.ID || saved.ConnectionID != alice.ConnectionID || saved.Model != alice.Model ||
		saved.Title != message.Text || saved.CreatedAt != baseTime || saved.UpdatedAt != message.CreatedAt {
		t.Fatalf("reopened chat = %+v, %+v, %v", saved, messages, err)
	}
	saved, messages, err = store.Load(ctx, "bob", alice.ID)
	if err != nil || saved.Owner != "bob" || saved.Title != "New chat" || len(messages) != 0 {
		t.Fatalf("other owner's chat = %+v, %+v, %v", saved, messages, err)
	}
	_, _, err = store.Load(ctx, "unknown", alice.ID)
	requireKind(t, err, errs.KindRequestNotFound)
	items, err := store.List(ctx, "alice", 0, 10)
	if err != nil || len(items) != 1 || items[0].Owner != "alice" {
		t.Fatalf("owner's list = %+v, %v", items, err)
	}
}

// Idempotency survives retries at a later time, and an in-flight reply may
// arrive after its owner deletes the conversation.
func TestMessageReplayAndLateAppendAfterDeletion(t *testing.T) {
	ctx := t.Context()
	store := openTestStore(t, filepath.Join(t.TempDir(), "controller.sqlite"))
	saveConversation(t, store, "alice", "one")
	saveConversation(t, store, "bob", "one")
	original := operatorchathistory.Message{Key: "request", Role: "user", Text: "First request", CreatedAt: baseTime}
	if inserted, err := store.Append(ctx, "alice", "one", original); !inserted || err != nil {
		t.Fatalf("append = %v, %v", inserted, err)
	}
	message := original
	message.CreatedAt = baseTime.Add(time.Hour)
	if inserted, err := store.Append(ctx, "alice", "one", message); inserted || err != nil {
		t.Fatalf("replay = %v, %v", inserted, err)
	}
	message.Text = "Different action"
	_, err := store.Append(ctx, "alice", "one", message)
	requireKind(t, err, errs.KindStateConflict)
	saved, messages, err := store.Load(ctx, "alice", "one")
	if err != nil || len(messages) != 1 || messages[0] != original || saved.UpdatedAt != baseTime {
		t.Fatalf("conflicting retry changed saved state: %+v, %+v, %v", saved, messages, err)
	}
	if err := store.Delete(ctx, "alice", "one"); err != nil {
		t.Fatal(err)
	}
	message.Key, message.Role = "assistant:request", "assistant"
	inserted, err := store.Append(ctx, "alice", "one", message)
	if inserted {
		t.Fatal("late append resurrected deleted conversation")
	}
	requireKind(t, err, errs.KindRequestNotFound)
	_, _, err = store.Load(ctx, "alice", "one")
	requireKind(t, err, errs.KindRequestNotFound)
	if _, _, err := store.Load(ctx, "bob", "one"); err != nil {
		t.Fatal(err)
	}
	// Reusing the test ID lets the public store API detect an orphaned
	// message rather than relying on SQLite implementation details.
	saveConversation(t, store, "alice", "one")
	_, messages, err = store.Load(ctx, "alice", "one")
	if err != nil || len(messages) != 0 {
		t.Fatalf("deleted transcript remains: %+v, %v", messages, err)
	}
}

func TestHistoryBoundsTranscriptReadAndListsByStableActivity(t *testing.T) {
	ctx := t.Context()
	store := openTestStore(t, filepath.Join(t.TempDir(), "controller.sqlite"))
	saveConversation(t, store, "alice", "b")
	saveConversation(t, store, "alice", "a")
	saveConversation(t, store, "alice", "active")
	firstTitle := "  First    prompt\n\t" + strings.Repeat("界", 100)
	for sequence := 0; sequence < operatorchathistory.MaxMessages+3; sequence++ {
		message := operatorchathistory.Message{
			Key: fmt.Sprintf("key-%d", sequence), Role: "user", Text: "Follow-up",
			CreatedAt: baseTime.Add(time.Duration(sequence+1) * time.Second),
		}
		if sequence == 0 {
			message.Role, message.Text = "assistant", "Early response"
		}
		if sequence == 1 {
			message.Text = firstTitle
		}
		if inserted, err := store.Append(ctx, "alice", "active", message); !inserted || err != nil {
			t.Fatalf("append %d = %v, %v", sequence, inserted, err)
		}
	}
	items, err := store.List(ctx, "alice", 0, 2)
	if err != nil || len(items) != 2 || items[0].ID != "active" || items[1].ID != "a" {
		t.Fatalf("first activity page = %+v, %v", items, err)
	}
	items, err = store.List(ctx, "alice", 2, 2)
	if err != nil || len(items) != 1 || items[0].ID != "b" {
		t.Fatalf("second activity page = %+v, %v", items, err)
	}
	saved, messages, err := store.Load(ctx, "alice", "active")
	if err != nil || len(messages) != operatorchathistory.MaxMessages ||
		saved.Title != "First prompt "+strings.Repeat("界", 67) || !utf8.ValidString(saved.Title) {
		t.Fatalf("bounded history: title %q and %d messages, %v", saved.Title, len(messages), err)
	}
	for index, message := range messages {
		if message.Key != fmt.Sprintf("key-%d", index+3) {
			t.Fatalf("transcript out of order at %d: %+v", index, message)
		}
	}
	old := operatorchathistory.Message{Key: "key-0", Role: "assistant", Text: "Early response", CreatedAt: baseTime}
	if inserted, err := store.Append(ctx, "alice", "active", old); inserted || err != nil {
		t.Fatalf("old message was dropped: %v, %v", inserted, err)
	}
}

func TestDatabaseFilesRemainPrivateAndRejectSymlink(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller.sqlite")
	store := openTestStore(t, path)
	saveConversation(t, store, "alice", "one")
	for _, file := range []string{path, path + "-wal", path + "-shm"} {
		info, err := os.Lstat(file)
		if err != nil {
			t.Fatal(err)
		}
		if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
			t.Fatalf("%s permissions = %v", filepath.Base(file), info.Mode())
		}
	}
	alias := filepath.Join(filepath.Dir(path), "alias.sqlite")
	if err := os.Symlink(path, alias); err != nil {
		t.Fatal(err)
	}
	_, err := Open(t.Context(), alias)
	requireKind(t, err, errs.KindStorageUnavailable)
}

func openTestStore(t *testing.T, path string) *Store {
	t.Helper()
	store, err := Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func saveConversation(t *testing.T, store *Store, owner, id string) operatorchathistory.Conversation {
	t.Helper()
	conversation := operatorchathistory.Conversation{
		ID: id, Owner: owner, ConnectionID: "connection", Model: "model", Title: "New chat",
		CreatedAt: baseTime, UpdatedAt: baseTime,
	}
	if err := store.Create(t.Context(), conversation); err != nil {
		t.Fatal(err)
	}
	return conversation
}

func requireKind(t *testing.T, err error, expected errs.Kind) {
	t.Helper()
	if kind, ok := errs.KindOf(err); !ok || kind != expected {
		t.Fatalf("expected error kind %v, got %v", expected, err)
	}
}
