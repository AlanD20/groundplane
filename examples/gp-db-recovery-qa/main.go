// gp-db-recovery-qa serves a disposable database consumer for recovery tests.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

var markerID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,95}$`)

type store struct {
	db              *sql.DB
	schema          string
	insert          string
	heldInsert      string
	lookup          string
	identity        string
	sessionIdentity string
}

type location struct {
	Database string `json:"database"`
	Primary  string `json:"primary"`
}

type marker struct {
	ID    string `json:"id"`
	Value string `json:"value"`
}

type writeAcknowledgement struct {
	marker
	location
}

func main() {
	initialize := flag.Bool("initialize", false, "create the fixture marker table and exit")
	check := flag.Bool("health", false, "check the running fixture HTTP process and exit")
	heldMarker := flag.String("hold-marker", "", "hold one transaction for the given fresh marker ID")
	heldTimeout := flag.Duration("hold-timeout", 15*time.Minute, "maximum time to hold the transaction")
	flag.Parse()
	if *heldMarker != "" && (*initialize || *check) {
		slog.Error("fixture stopped", "error", "hold-marker cannot be combined with health or initialize")
		os.Exit(1)
	}
	if *check {
		client := &http.Client{Timeout: time.Second}
		response, err := client.Get("http://127.0.0.1:8080/health")
		if err != nil {
			os.Exit(1)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusNoContent {
			os.Exit(1)
		}
		return
	}
	if err := run(*initialize, *heldMarker, *heldTimeout); err != nil {
		slog.Error("fixture stopped", "error", err)
		os.Exit(1)
	}
}

func run(initialize bool, heldMarker string, heldTimeout time.Duration) error {
	if heldMarker != "" && (!markerID.MatchString(heldMarker) || heldTimeout <= 0 || heldTimeout > time.Hour) {
		return errors.New("hold-marker requires a valid marker ID and hold-timeout up to one hour")
	}
	data, err := openStore()
	if err != nil {
		return err
	}
	defer data.db.Close()
	if heldMarker != "" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		ctx, cancel := context.WithTimeout(ctx, heldTimeout)
		defer cancel()
		return data.holdMarker(ctx, heldMarker, os.Stdin, os.Stdout)
	}

	if initialize {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := data.db.ExecContext(ctx, data.schema); err != nil {
			return errors.New("could not initialize fixture database")
		}
		return nil
	}

	router := http.NewServeMux()
	router.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	router.HandleFunc("GET /ready", data.ready)
	router.HandleFunc("GET /markers/{id}", data.read)
	router.HandleFunc("PUT /markers/{id}", data.write)
	server := &http.Server{
		Addr:              ":8080",
		Handler:           router,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       4 * time.Second,
		WriteTimeout:      5 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func openStore() (store, error) {
	host, dbName, user := os.Getenv("DB_HOST"), os.Getenv("DB_NAME"), os.Getenv("DB_USER")
	password := os.Getenv("DB_PASSWORD")
	if host == "" || dbName == "" || user == "" || password == "" {
		return store{}, errors.New("DB_HOST, DB_NAME, DB_USER and DB_PASSWORD are required")
	}
	port := os.Getenv("DB_PORT")
	data := store{
		schema: `CREATE TABLE IF NOT EXISTS gp_recovery_qa_markers (
			marker_id VARCHAR(96) PRIMARY KEY,
			marker_value VARCHAR(128) NOT NULL
		)`,
	}
	switch os.Getenv("DB_ENGINE") {
	case "postgres":
		if port == "" {
			port = "5432"
		}
		address := &url.URL{
			Scheme:   "postgres",
			User:     url.UserPassword(user, password),
			Host:     net.JoinHostPort(host, port),
			Path:     "/" + dbName,
			RawQuery: "sslmode=disable&connect_timeout=2",
		}
		config, err := pgx.ParseConfig(address.String())
		if err != nil {
			return store{}, errors.New("invalid PostgreSQL connection configuration")
		}
		data.db = stdlib.OpenDB(*config)
		data.heldInsert = `INSERT INTO gp_recovery_qa_markers (marker_id, marker_value) VALUES ($1, $2)`
		data.insert = data.heldInsert + ` ON CONFLICT (marker_id) DO NOTHING`
		data.lookup = `SELECT marker_value FROM gp_recovery_qa_markers WHERE marker_id = $1`
		data.identity = `SELECT current_database(), host(inet_server_addr()) || ':' || inet_server_port()
			|| '@' || EXTRACT(EPOCH FROM pg_postmaster_start_time())::text
			WHERE NOT pg_is_in_recovery() AND current_setting('transaction_read_only') = 'off'`
		data.sessionIdentity = `SELECT pg_backend_pid()`
	case "mysql":
		if port == "" {
			port = "3306"
		}
		config := mysql.NewConfig()
		config.User, config.Passwd, config.DBName = user, password, dbName
		config.Net, config.Addr = "tcp", net.JoinHostPort(host, port)
		config.Timeout = 2 * time.Second
		config.ReadTimeout = 2 * time.Second
		config.WriteTimeout = 2 * time.Second
		connector, err := mysql.NewConnector(config)
		if err != nil {
			return store{}, errors.New("invalid MySQL connection configuration")
		}
		data.db = sql.OpenDB(connector)
		data.schema += " ENGINE=InnoDB"
		data.heldInsert = `INSERT INTO gp_recovery_qa_markers (marker_id, marker_value) VALUES (?, ?)`
		data.insert = data.heldInsert + ` ON DUPLICATE KEY UPDATE marker_id = marker_id`
		data.lookup = `SELECT marker_value FROM gp_recovery_qa_markers WHERE marker_id = ?`
		data.identity = `SELECT DATABASE(), @@server_uuid WHERE NOT @@global.read_only AND NOT @@global.super_read_only`
		data.sessionIdentity = `SELECT CONNECTION_ID()`
	default:
		return store{}, errors.New("DB_ENGINE must be postgres or mysql")
	}

	data.db.SetMaxOpenConns(4)
	// Each request dials the configured endpoint again so the witness observes
	// its current target and does not keep a pool connection to a retired server.
	data.db.SetMaxIdleConns(0)
	return data, nil
}

func (s store) ready(w http.ResponseWriter, request *http.Request) {
	ctx, cancel := context.WithTimeout(request.Context(), 3*time.Second)
	defer cancel()
	var current location
	if err := s.db.QueryRowContext(ctx, s.identity).Scan(&current.Database, &current.Primary); err != nil {
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	reply(w, http.StatusOK, current)
}

func (s store) read(w http.ResponseWriter, request *http.Request) {
	id := request.PathValue("id")
	if !markerID.MatchString(id) {
		http.Error(w, "invalid marker ID", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), 3*time.Second)
	defer cancel()
	row := marker{ID: id}
	err := s.db.QueryRowContext(ctx, s.lookup, id).Scan(&row.Value)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		reply(w, http.StatusNotFound, struct {
			ID      string `json:"id"`
			Present bool   `json:"present"`
		}{ID: id})
	case err != nil:
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
	default:
		reply(w, http.StatusOK, row)
	}
}

func (s store) write(w http.ResponseWriter, request *http.Request) {
	id := request.PathValue("id")
	if !markerID.MatchString(id) {
		http.Error(w, "invalid marker ID", http.StatusBadRequest)
		return
	}
	request.Body = http.MaxBytesReader(w, request.Body, 512)
	var input struct {
		Value string `json:"value"`
	}
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil || len(input.Value) == 0 || len(input.Value) > 128 {
		http.Error(w, "invalid marker value", http.StatusBadRequest)
		return
	}
	if err := decoder.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		http.Error(w, "invalid marker payload", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(request.Context(), 3*time.Second)
	defer cancel()
	row, err := s.commitMarker(ctx, id, input.Value)
	switch {
	case err != nil:
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
	case row.Value != input.Value:
		http.Error(w, "marker ID already has a different value", http.StatusConflict)
	default:
		reply(w, http.StatusOK, row)
	}
}

func (s store) commitMarker(ctx context.Context, id, value string) (writeAcknowledgement, error) {
	row := writeAcknowledgement{marker: marker{ID: id}}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return row, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, s.insert, id, value); err != nil {
		return row, err
	}
	if err := tx.QueryRowContext(ctx, s.lookup, id).Scan(&row.Value); err != nil {
		return row, err
	}
	if row.Value != value {
		return row, nil
	}
	// This read shares the transaction's physical connection. A separate
	// readiness probe could already be routed to a different primary.
	if err := tx.QueryRowContext(ctx, s.identity).Scan(&row.Database, &row.Primary); err != nil {
		return row, err
	}
	if row.Database == "" || row.Primary == "" {
		return row, errors.New("write transaction has no primary identity")
	}
	return row, tx.Commit()
}

func reply(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		slog.Debug("fixture response interrupted")
	}
}
