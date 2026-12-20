package composehelper

import (
	"context"
	"path/filepath"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

// PostgresReplicationAccessStaging names a dedicated directory already
// allocated by the protected file owner. The directory cannot be the live
// PGDATA directory or another workload's mounted volume.
type PostgresReplicationAccessStaging struct {
	Directory string
	Storage   backingchange.PostgresStorageIdentity
}

type PostgresReplicationAccessSide uint8

const (
	PostgresReplicationSourceAccess PostgresReplicationAccessSide = iota + 1
	PostgresReplicationStandbyAccess
)

func postgresReplicationStagingFiles(target PostgresReplicationAccessStaging, side PostgresReplicationAccessSide,
	access PostgresReplicationAccessFiles,
) ([]PostgresReplicationAccessFile, error) {
	var files []PostgresReplicationAccessFile
	var allowed []string
	var stagePrefix string
	switch side {
	case PostgresReplicationSourceAccess:
		files = access.SourceFiles
		stagePrefix = "gp-pg-source-access-"
		allowed = []string{"pg_hba.conf", "postgresql.auto.conf", "source-ca.crt", "server.crt", "server.key"}
	case PostgresReplicationStandbyAccess:
		files = access.StandbyFiles
		stagePrefix = "gp-pg-standby-access-"
		allowed = []string{
			"postgresql.conf",
			"pg_hba.conf",
			"pg_ident.conf",
			"source-ca.crt",
			"client.crt",
			"client.key",
		}
	default:
		return nil, invalidReplicationProbe()
	}
	if access.SourceConfig.Validate() != nil || access.StandbyConfig.Validate() != nil ||
		access.TLS.Validate() != nil ||
		ids.Validate(ids.KindAttempt, access.AttemptID) != nil ||
		filepath.Base(target.Directory) != stagePrefix+strings.ToLower(access.AttemptID) ||
		len(files) != len(allowed) {
		return nil, invalidReplicationProbe()
	}
	seen := make([]string, 0, len(files))
	for _, file := range files {
		if !slices.Contains(allowed, file.Name) || slices.Contains(seen, file.Name) || file.Mode != 0o600 ||
			len(file.Content) > 2*1024*1024 ||
			(len(file.Content) == 0 && file.Name != "pg_ident.conf") {
			return nil, invalidReplicationProbe()
		}
		seen = append(seen, file.Name)
	}
	return files, nil
}

// StagePostgresReplicationAccess writes the closed projection to a new empty
// attempt directory. Interrupted or duplicate writes leave existing evidence
// intact for readback and cleanup under its original custody.
func StagePostgresReplicationAccess(
	ctx context.Context,
	target PostgresReplicationAccessStaging,
	side PostgresReplicationAccessSide,
	access PostgresReplicationAccessFiles,
) error {
	files, err := postgresReplicationStagingFiles(target, side, access)
	if err != nil {
		return err
	}
	return writePostgresReplicationStage(ctx, target, files, 70, 70)
}

func ConfirmPostgresReplicationAccessStaging(
	ctx context.Context,
	target PostgresReplicationAccessStaging,
	side PostgresReplicationAccessSide,
	access PostgresReplicationAccessFiles,
) error {
	files, err := postgresReplicationStagingFiles(target, side, access)
	if err != nil {
		return err
	}
	return readPostgresReplicationStage(ctx, target, files, 70, 70)
}
