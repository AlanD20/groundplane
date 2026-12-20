package main

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestHeldMarkerCommitsOnceOnThePinnedSessionOnlyAfterOperatorGate(t *testing.T) {
	for _, test := range []struct {
		name    string
		input   string
		commit  error
		outcome string
		accept  bool
	}{
		{name: "closed input"},
		{name: "truncated command", input: heldCommitCommand},
		{name: "wrong command", input: "commit\n"},
		{name: "unfenced primary commits", input: heldCommitCommand + "\n", outcome: "committed"},
		{name: "lost predecessor connection", input: heldCommitCommand + "\n", commit: driver.ErrBadConn, outcome: "connection_lost", accept: true},
		{name: "server shut down", input: heldCommitCommand + "\n", commit: &pgconn.PgError{Code: "57P01", Message: "redacted"},
			outcome: "server_shutdown", accept: true},
		{name: "other error is inconclusive", input: heldCommitCommand + "\n", commit: errors.New("private detail"), outcome: "inconclusive"},
		{name: "timeout is inconclusive", input: heldCommitCommand + "\n", commit: context.DeadlineExceeded, outcome: "inconclusive"},
	} {
		t.Run(test.name, func(t *testing.T) {
			engine := &heldTestDriver{commit: test.commit}
			database := sql.OpenDB(engine)
			defer database.Close()
			data := store{db: database, identity: "identity", sessionIdentity: "session", heldInsert: "insert"}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			var output bytes.Buffer
			err := data.holdMarker(ctx, "held-fixture", strings.NewReader(test.input), &output)
			if (err == nil) != test.accept {
				t.Fatalf("hold returned %v, want accepted %t: %s", err, test.accept, output.String())
			}
			steps := []string{"connect", "begin", "identity", "session", "insert"}
			if test.outcome == "" {
				steps = append(steps, "rollback")
			} else {
				steps = append(steps, "commit")
			}
			if !slices.Equal(engine.calls, steps) {
				t.Fatalf("operations = %v, want one physical transaction with %v", engine.calls, steps)
			}
			var events []heldSessionEvent
			decoder := json.NewDecoder(&output)
			for {
				var event heldSessionEvent
				if err := decoder.Decode(&event); errors.Is(err, io.EOF) {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				if event.MarkerID != "held-fixture" || event.Database != "app" || event.Primary != "incumbent" || event.SessionID != "42" || event.At.IsZero() {
					t.Fatalf("evidence lost session identity: %+v", event)
				}
				events = append(events, event)
			}
			if len(events) == 0 || events[0].Event != "ready" {
				t.Fatalf("missing readiness evidence: %+v", events)
			}
			if test.outcome == "" && len(events) != 1 || test.outcome != "" && (len(events) != 3 || events[1].Event != "commit_attempt" ||
				events[2].Event != "commit_result" || events[2].Outcome != test.outcome) {
				t.Fatalf("unexpected gate evidence: %+v", events)
			}
		})
	}
}

type heldTestDriver struct {
	calls  []string
	commit error
}

func (database *heldTestDriver) Connect(context.Context) (driver.Conn, error) {
	database.calls = append(database.calls, "connect")
	return database, nil
}

func (database *heldTestDriver) Driver() driver.Driver { return database }
func (*heldTestDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("expected use of the connector")
}

func (*heldTestDriver) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected Prepare")
}

func (*heldTestDriver) Close() error { return nil }
func (database *heldTestDriver) Begin() (driver.Tx, error) {
	database.calls = append(database.calls, "begin")
	return database, nil
}

func (database *heldTestDriver) Commit() error {
	database.calls = append(database.calls, "commit")
	return database.commit
}

func (database *heldTestDriver) Rollback() error {
	database.calls = append(database.calls, "rollback")
	return nil
}

func (database *heldTestDriver) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	database.calls = append(database.calls, query)
	switch query {
	case "identity":
		return &heldTestRows{columns: []string{"database", "primary"}, values: []driver.Value{"app", "incumbent"}}, nil
	case "session":
		return &heldTestRows{columns: []string{"session"}, values: []driver.Value{int64(42)}}, nil
	default:
		return nil, errors.New("unexpected query")
	}
}

func (database *heldTestDriver) ExecContext(_ context.Context, query string, arguments []driver.NamedValue) (driver.Result, error) {
	database.calls = append(database.calls, query)
	if query != "insert" || len(arguments) != 2 || arguments[0].Value != "held-fixture" {
		return nil, errors.New("unexpected marker insert")
	}
	return driver.RowsAffected(1), nil
}

type heldTestRows struct {
	columns []string
	values  []driver.Value
}

func (rows *heldTestRows) Columns() []string { return rows.columns }
func (*heldTestRows) Close() error           { return nil }
func (rows *heldTestRows) Next(target []driver.Value) error {
	if rows.values == nil {
		return io.EOF
	}
	copy(target, rows.values)
	rows.values = nil
	return nil
}
