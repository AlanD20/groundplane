package backupvolumefs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"path"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupvolume"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	postgresStageReceipt = ".groundplane-postgres16-observation.json"
	mysqlStageReceipt    = ".groundplane-mysql84-observation.json"
)

// VerifyInstanceArchiveShape checks the private staging layout selected by the
// sealed engine format. Callers must still prove the canonical archive bytes and
// run the engine's integrity and catalog checks before accepting a restore.
func VerifyInstanceArchiveShape(
	ctx context.Context,
	format backupobject.SourceFormat,
	entries []backupvolume.Entry,
) error {
	if ctx == nil || len(entries) < 2 || len(entries) > backupobject.MaximumInstanceEntries ||
		!bytes.Equal(entries[0].Path, []byte(".")) || entries[0].Kind != backupvolume.EntryDirectory {
		return invalidInstanceShape("database instance archive root or entry count is invalid")
	}

	var root string
	var required map[string]backupvolume.EntryKind
	switch format {
	case backupobject.SourceFormatPostgresInstance:
		root = "data"
		required = map[string]backupvolume.EntryKind{
			"data":                   backupvolume.EntryDirectory,
			"data/base":              backupvolume.EntryDirectory,
			"data/global":            backupvolume.EntryDirectory,
			"data/pg_wal":            backupvolume.EntryDirectory,
			"data/PG_VERSION":        backupvolume.EntryRegular,
			"data/backup_label":      backupvolume.EntryRegular,
			"data/backup_manifest":   backupvolume.EntryRegular,
			"data/global/pg_control": backupvolume.EntryRegular,
		}
	case backupobject.SourceFormatMySQLInstance:
		root = "dump"
		required = map[string]backupvolume.EntryKind{
			"dump":                  backupvolume.EntryDirectory,
			"dump/@.json":           backupvolume.EntryRegular,
			"dump/@.done.json":      backupvolume.EntryRegular,
			"dump/@.checksums.json": backupvolume.EntryRegular,
		}
	default:
		return invalidInstanceShape("database instance archive format is unsupported")
	}

	directories := map[string]bool{".": true}
	for index, entry := range entries[1:] {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := string(entry.Path)
		if bytes.Compare(entries[index].Path, entry.Path) >= 0 ||
			len(name) > backupvolume.MaxPathBytes || strings.ContainsRune(name, 0) || path.Clean(name) != name ||
			(name != root && !strings.HasPrefix(name, root+"/")) {
			return invalidInstanceShape("database instance archive contains a path outside its engine layout")
		}
		if entry.Kind != backupvolume.EntryDirectory && entry.Kind != backupvolume.EntryRegular {
			return invalidInstanceShape("database instance archive contains an unsupported member")
		}
		switch path.Base(name) {
		case postgresStageReceipt, mysqlStageReceipt:
			return invalidInstanceShape("database instance archive contains a private writer receipt")
		}
		if !directories[path.Dir(name)] {
			return invalidInstanceShape("database instance archive member has no directory parent")
		}
		if entry.Kind == backupvolume.EntryDirectory {
			directories[name] = true
		}
		if format == backupobject.SourceFormatPostgresInstance {
			switch name {
			case "data/postmaster.pid", "data/postmaster.opts", "data/recovery.signal", "data/standby.signal":
				return invalidInstanceShape("PostgreSQL instance archive contains active runtime state")
			case "data/PG_VERSION":
				if entry.SizeBytes != 3 || entry.ContentSHA256 != sha256.Sum256([]byte("16\n")) {
					return invalidInstanceShape("PostgreSQL instance archive requires a version 16 data directory")
				}
			}
			if name == "data/tablespace_map" || strings.HasPrefix(name, "data/pg_tblspc/") {
				return invalidInstanceShape("PostgreSQL instance archive contains an external tablespace")
			}
		} else if name != root && (entry.Kind != backupvolume.EntryRegular || path.Dir(name) != root) {
			return invalidInstanceShape("MySQL instance archive contains a non-file dump member")
		}
		if kind, ok := required[name]; ok {
			if kind != entry.Kind || (kind == backupvolume.EntryRegular && entry.SizeBytes == 0) {
				return invalidInstanceShape("database instance archive contains invalid engine metadata")
			}
			delete(required, name)
		}
	}
	if len(required) != 0 {
		return invalidInstanceShape("database instance archive is missing required engine metadata")
	}
	return nil
}

func invalidInstanceShape(message string) error {
	return errs.New(errs.KindValidationFailed, message)
}
