package main

import (
	"bufio"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"net"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

const heldCommitCommand = "check-after-fence"

type heldSessionEvent struct {
	Event     string    `json:"event"`
	At        time.Time `json:"at"`
	MarkerID  string    `json:"marker_id"`
	SessionID string    `json:"session_id"`
	location
	Outcome string `json:"outcome,omitempty"`
}

// holdMarker keeps sql.Tx pinned to the original database connection. The
// operator gate never invokes an independent query or retries the COMMIT.
func (s store) holdMarker(ctx context.Context, id string, input io.Reader, output io.Writer) error {
	setup, cancelSetup := context.WithTimeout(ctx, 3*time.Second)
	defer cancelSetup()
	conn, err := s.db.Conn(setup)
	if err != nil {
		return errors.New("could not connect the held predecessor session")
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return errors.New("could not begin the held predecessor transaction")
	}
	defer tx.Rollback()
	event := heldSessionEvent{MarkerID: id}
	if err := tx.QueryRowContext(setup, s.identity).Scan(&event.Database, &event.Primary); err != nil ||
		event.Database == "" || event.Primary == "" {
		return errors.New("held predecessor session did not identify a writable database")
	}
	if err := tx.QueryRowContext(setup, s.sessionIdentity).Scan(&event.SessionID); err != nil || event.SessionID == "" {
		return errors.New("could not read the held database session identity")
	}
	if _, err := tx.ExecContext(setup, s.heldInsert, id, "held-predecessor-probe"); err != nil {
		return errors.New("could not insert a fresh uncommitted held marker")
	}
	cancelSetup()
	evidence := json.NewEncoder(output)
	if err := writeHeldEvent(evidence, event, "ready", ""); err != nil {
		return err
	}
	if err := awaitHeldCommit(ctx, input); err != nil {
		return err
	}
	if err := writeHeldEvent(evidence, event, "commit_attempt", ""); err != nil {
		return err
	}
	if ctx.Err() != nil {
		return errors.New("held session expired before checking commit")
	}
	commitErr := tx.Commit()
	outcome := classifyHeldCommit(ctx, commitErr)
	if err := writeHeldEvent(evidence, event, "commit_result", outcome); err != nil {
		return err
	}
	if outcome != "connection_lost" && outcome != "server_shutdown" {
		return errors.New("held predecessor COMMIT outcome did not establish connection exclusion")
	}
	return nil
}

func writeHeldEvent(evidence *json.Encoder, event heldSessionEvent, state, outcome string) error {
	event.Event, event.Outcome, event.At = state, outcome, time.Now().UTC()
	if err := evidence.Encode(event); err != nil {
		return errors.New("could not record held session evidence")
	}
	return nil
}

func awaitHeldCommit(ctx context.Context, input io.Reader) error {
	command := make(chan bool, 1)
	go func() {
		reader := bufio.NewReaderSize(input, 64)
		line, err := reader.ReadSlice('\n')
		command <- err == nil && string(line) == heldCommitCommand+"\n"
	}()
	select {
	case <-ctx.Done():
		return errors.New("held session expired without an explicit commit check")
	case accepted := <-command:
		if !accepted {
			return errors.New("held session ended without check-after-fence")
		}
	}
	return nil
}

// A timeout or unrelated transaction error is inconclusive. Driver error text
// may include connection configuration, so the evidence contains only fixed
// classifications. A disconnect may lose a result and still needs readback.
func classifyHeldCommit(ctx context.Context, err error) string {
	if err == nil {
		return "committed"
	}
	var transport net.Error
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.As(err, &transport) && transport.Timeout() {
		return "inconclusive"
	}
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) && (postgresError.Code == "57P01" || postgresError.Code == "57P02") {
		return "server_shutdown"
	}
	var mysqlError *mysql.MySQLError
	if errors.As(err, &mysqlError) && mysqlError.Number == 1053 {
		return "server_shutdown"
	}
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, mysql.ErrInvalidConn) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) || errors.Is(err, net.ErrClosed) {
		return "connection_lost"
	}
	return "inconclusive"
}
