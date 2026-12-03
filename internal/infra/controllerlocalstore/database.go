// Package controllerlocalstore persists Controller-local operator state in SQLite.
package controllerlocalstore

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"

	"github.com/AlanD20/groundplane/internal/common/operatorchathistory"
	"github.com/AlanD20/groundplane/pkg/errs"
	_ "modernc.org/sqlite"
)

type Store struct {
	database *sql.DB
}

var _ operatorchathistory.Store = (*Store)(nil)

// Open initializes or reopens the private Controller-local database.
func Open(ctx context.Context, path string) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(path) {
		return nil, errs.New(errs.KindValidationFailed, "Controller-local database path must be absolute")
	}
	path = filepath.Clean(path)
	if err := preparePath(path); err != nil {
		return nil, err
	}
	options := url.Values{
		"_pragma": {"busy_timeout(2000)", "foreign_keys(ON)", "synchronous(FULL)"},
	}
	dsn := (&url.URL{Scheme: "file", Path: path, RawQuery: options.Encode()}).String()
	database, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, storageError(err)
	}
	database.SetMaxOpenConns(1)
	database.SetMaxIdleConns(1)
	if err := configure(ctx, database); err != nil {
		_ = database.Close()
		return nil, err
	}
	if err := secureFiles(path); err != nil {
		_ = database.Close()
		return nil, err
	}
	return &Store{database: database}, nil
}

func (store *Store) Close() error {
	if store == nil || store.database == nil {
		return nil
	}
	if err := store.database.Close(); err != nil {
		return storageError(err)
	}
	return nil
}

func preparePath(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return storageError(err)
	}
	if err := secureFiles(path); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if os.IsExist(err) {
		return nil
	}
	if err != nil {
		return storageError(err)
	}
	if err := file.Close(); err != nil {
		return storageError(err)
	}
	return nil
}

func secureFiles(path string) error {
	for _, file := range []string{path, path + "-wal", path + "-shm"} {
		info, err := os.Lstat(file)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return storageError(err)
		}
		if !info.Mode().IsRegular() {
			return errs.New(errs.KindStorageUnavailable, "Controller-local database file is not regular")
		}
		if err := os.Chmod(file, 0o600); err != nil {
			return storageError(err)
		}
	}
	return nil
}

func configure(ctx context.Context, database *sql.DB) error {
	if err := migrate(ctx, database); err != nil {
		return err
	}
	var mode string
	if err := database.QueryRowContext(ctx, `PRAGMA journal_mode = WAL`).Scan(&mode); err != nil {
		return storageError(err)
	}
	if mode != "wal" {
		return errs.New(errs.KindStorageUnavailable, "Controller-local database requires WAL")
	}
	return nil
}

func storageError(err error) error {
	return errs.Wrap(errs.KindStorageUnavailable, err)
}
