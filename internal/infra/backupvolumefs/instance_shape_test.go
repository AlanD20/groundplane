package backupvolumefs

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupvolume"
)

func TestVerifyInstanceArchiveShape(t *testing.T) {
	postgres := []backupvolume.Entry{
		instanceDirectory("."),
		instanceDirectory("data"),
		instanceDirectory("data/base"),
		instanceDirectory("data/global"),
		instanceDirectory("data/pg_wal"),
		instanceFile("data/PG_VERSION", "16\n"),
		instanceFile("data/backup_label", "backup label"),
		instanceFile("data/backup_manifest", "manifest"),
		instanceFile("data/global/pg_control", "control"),
		instanceFile("data/pg_wal/000000010000000000000002", "wal"),
	}
	mysql := []backupvolume.Entry{
		instanceDirectory("."),
		instanceDirectory("dump"),
		instanceFile("dump/@.checksums.json", "{}"),
		instanceFile("dump/@.done.json", "{}"),
		instanceFile("dump/@.json", "{}"),
		instanceFile("dump/app@event@@0.tsv.zst", "data chunk"),
	}
	for _, test := range []struct {
		name   string
		format backupobject.SourceFormat
		tree   []backupvolume.Entry
		ok     bool
	}{
		{"PostgreSQL plain base", backupobject.SourceFormatPostgresInstance, postgres, true},
		{"MySQL Shell", backupobject.SourceFormatMySQLInstance, mysql, true},
		{"mismatched engine", backupobject.SourceFormatPostgresInstance, mysql, false},
		{"wrong PostgreSQL major", backupobject.SourceFormatPostgresInstance,
			replaceInstanceEntry(postgres, instanceFile("data/PG_VERSION", "17\n")), false},
		{"missing MySQL completion marker", backupobject.SourceFormatMySQLInstance,
			slices.DeleteFunc(slices.Clone(mysql), func(e backupvolume.Entry) bool {
				return string(e.Path) == "dump/@.done.json"
			}), false},
		{"extra stage member", backupobject.SourceFormatMySQLInstance,
			append(slices.Clone(mysql), instanceFile("extra", "data")), false},
		{"private MySQL receipt in remote archive", backupobject.SourceFormatMySQLInstance,
			append(slices.Clone(mysql), instanceFile(".groundplane-mysql84-observation.json", "{}")), false},
		{"private PostgreSQL receipt in remote archive", backupobject.SourceFormatPostgresInstance,
			append(slices.Clone(postgres), instanceFile(".groundplane-postgres16-observation.json", "{}")), false},
		{"private receipt nested inside engine payload", backupobject.SourceFormatPostgresInstance,
			append(slices.Clone(postgres), instanceFile("data/.groundplane-postgres16-observation.json", "{}")), false},
		{"nested MySQL dump", backupobject.SourceFormatMySQLInstance,
			append(slices.Clone(mysql), instanceDirectory("dump/extra")), false},
		{"PostgreSQL tablespace", backupobject.SourceFormatPostgresInstance,
			append(slices.Clone(postgres), instanceFile("data/pg_tblspc/16384", "path")), false},
		{"PostgreSQL standby state", backupobject.SourceFormatPostgresInstance,
			append(slices.Clone(postgres), instanceFile("data/standby.signal", "")), false},
		{"traversal", backupobject.SourceFormatPostgresInstance,
			append(slices.Clone(postgres), instanceFile("data/base/../extra", "data")), false},
		{"duplicate header", backupobject.SourceFormatMySQLInstance,
			append(slices.Clone(mysql), instanceFile("dump/@.json", "{}")), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			entries := slices.Clone(test.tree)
			slices.SortFunc(entries, func(a, b backupvolume.Entry) int { return bytes.Compare(a.Path, b.Path) })
			if err := VerifyInstanceArchiveShape(t.Context(), test.format, entries); (err == nil) != test.ok {
				t.Fatalf("shape verification = %v, want success %t", err, test.ok)
			}
		})
	}
}

func instanceDirectory(name string) backupvolume.Entry {
	return backupvolume.Entry{Path: []byte(name), Kind: backupvolume.EntryDirectory, Mode: 0o700}
}

func instanceFile(name, content string) backupvolume.Entry {
	return backupvolume.Entry{
		Path: []byte(name), Kind: backupvolume.EntryRegular, Mode: 0o600,
		SizeBytes: uint64(len(content)), ContentSHA256: sha256.Sum256([]byte(content)),
	}
}

func replaceInstanceEntry(entries []backupvolume.Entry, entry backupvolume.Entry) []backupvolume.Entry {
	result := slices.Clone(entries)
	for i := range result {
		if bytes.Equal(result[i].Path, entry.Path) {
			result[i] = entry
		}
	}
	return result
}
