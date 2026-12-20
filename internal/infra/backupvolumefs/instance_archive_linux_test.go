//go:build linux

package backupvolumefs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
)

func TestInstanceStageRoundTrip(t *testing.T) {
	bounds := InstanceArchiveBounds{MaxEntries: 30, MaxTreeBytes: 1024, MaxPlaintextBytes: 16 << 10}
	for _, test := range []struct {
		name        string
		format      backupobject.SourceFormat
		receiptName string
		files       map[string]string
	}{
		{
			"PostgreSQL", backupobject.SourceFormatPostgresInstance, ".groundplane-postgres16-observation.json",
			map[string]string{
				"data/PG_VERSION":                      "16\n",
				"data/base/1/11":                       "row data",
				"data/global/pg_control":               "control",
				"data/pg_wal/000000010000000000000002": "wal",
				"data/backup_label":                    "label",
				"data/backup_manifest":                 "manifest",
			},
		},
		{
			"MySQL", backupobject.SourceFormatMySQLInstance, ".groundplane-mysql84-observation.json",
			map[string]string{
				"dump/@.checksums.json": "{}",
				"dump/@.done.json":      "{}",
				"dump/@.json":           "{}",
				"dump/app@@0.tsv.zst":   "row data",
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			origin := t.TempDir()
			source := openTestInstanceStage(t, origin, bounds)
			var total uint64
			for name, content := range test.files {
				target := filepath.Join(origin, name)
				if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(target, []byte(content), 0o640); err != nil {
					t.Fatal(err)
				}
				total += uint64(len(content))
			}
			var captured bytes.Buffer
			evidence, err := source.Capture(t.Context(), &captured, test.format)
			if err != nil {
				t.Fatal(err)
			}
			if evidence.TreeSizeBytes != total {
				t.Fatalf("captured file bytes = %d, want %d", evidence.TreeSizeBytes, total)
			}
			receiptPath := filepath.Join(origin, test.receiptName)
			if err := os.WriteFile(receiptPath, []byte(`{"private":true}`), 0o600); err != nil {
				t.Fatal(err)
			}
			var withReceipt bytes.Buffer
			receiptEvidence, err := source.Capture(t.Context(), &withReceipt, test.format)
			if err != nil || receiptEvidence != evidence || !bytes.Equal(withReceipt.Bytes(), captured.Bytes()) {
				t.Fatalf("root-level receipt changed the sealed archive: %v", err)
			}
			proved, err := InspectInstanceArchive(t.Context(), bytes.NewReader(captured.Bytes()), test.format,
				bounds, evidence)
			if err != nil || len(proved.Entries) <= len(test.files) {
				t.Fatalf("inspect got %d entries, error %v", len(proved.Entries), err)
			}

			destination := t.TempDir()
			replacement := openTestInstanceStage(t, destination, bounds)
			trailed := append(bytes.Clone(captured.Bytes()), 0)
			if err := replacement.Materialize(t.Context(), bytes.NewReader(trailed), test.format, evidence); err == nil {
				t.Fatal("materialized source with trailing bytes")
			}
			changed := bytes.Clone(captured.Bytes())
			at := bytes.Index(changed, []byte("row data"))
			if at < 0 {
				t.Fatal("captured archive lacks the known data bytes")
			}
			changed[at] ^= 1
			if err := replacement.Materialize(t.Context(), bytes.NewReader(changed), test.format, evidence); err == nil {
				t.Fatal("materialized source with altered file content")
			}
			if files, err := os.ReadDir(destination); err != nil || len(files) != 0 {
				t.Fatalf("invalid source changed the staging directory: %v, %v", files, err)
			}
			if err := replacement.Materialize(t.Context(), bytes.NewReader(captured.Bytes()), test.format, evidence); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(destination, test.receiptName)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("materialization included the private receipt: %v", err)
			}
			for name, want := range test.files {
				target := filepath.Join(destination, name)
				got, err := os.ReadFile(target)
				if err != nil || string(got) != want {
					t.Fatalf("restored %s = %q, error %v", name, got, err)
				}
				info, err := os.Stat(target)
				if err != nil || info.Mode().Perm() != 0o640 {
					t.Fatalf("restored file %s has incorrect mode: %v, %v", name, info, err)
				}
			}
			if err := replacement.Materialize(t.Context(), bytes.NewReader(captured.Bytes()), test.format, evidence); err == nil {
				t.Fatal("materialized into a nonempty stage")
			}
		})
	}
}

func TestInstanceStageRejectsInvalidOrChangingReceipt(t *testing.T) {
	bounds := InstanceArchiveBounds{MaxEntries: 30, MaxTreeBytes: 1024, MaxPlaintextBytes: 16 << 10}
	origin := t.TempDir()
	stage := openTestInstanceStage(t, origin, bounds)
	format := backupobject.SourceFormatMySQLInstance
	if err := os.Mkdir(filepath.Join(origin, "dump"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"@.json", "@.done.json", "@.checksums.json"} {
		if err := os.WriteFile(filepath.Join(origin, "dump", name), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	receipt := filepath.Join(origin, ".groundplane-mysql84-observation.json")
	for _, test := range []struct {
		name string
		make func() error
	}{
		{"wrong engine", func() error {
			return os.WriteFile(filepath.Join(origin, ".groundplane-postgres16-observation.json"), []byte("{}"), 0o600)
		}},
		{"empty", func() error { return os.WriteFile(receipt, nil, 0o600) }},
		{"oversized", func() error { return os.WriteFile(receipt, bytes.Repeat([]byte{1}, 513), 0o600) }},
		{"not private", func() error { return os.WriteFile(receipt, []byte("{}"), 0o644) }},
		{"directory", func() error { return os.Mkdir(receipt, 0o700) }},
		{"symlink", func() error { return os.Symlink(filepath.Join(origin, "dump", "@.json"), receipt) }},
		{"hard link", func() error { return os.Link(filepath.Join(origin, "dump", "@.json"), receipt) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := test.make(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = os.Remove(receipt)
				_ = os.Remove(filepath.Join(origin, ".groundplane-postgres16-observation.json"))
			}()
			var result bytes.Buffer
			if _, err := stage.Capture(t.Context(), &result, format); err == nil || result.Len() != 0 {
				t.Fatalf("invalid receipt produced %d archive bytes, error %v", result.Len(), err)
			}
		})
	}

	if err := os.WriteFile(receipt, []byte(`{"private":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	mutation := &mutateStageOnceWriter{
		mutate: func() error { return os.WriteFile(receipt, []byte(`{"private":null}`), 0o600) },
	}
	evidence, err := stage.Capture(t.Context(), mutation, format)
	if err == nil || evidence != (InstanceTarEvidence{}) {
		t.Fatalf("changed stage receipt was sealed: %+v, %v", evidence, err)
	}
}

type mutateStageOnceWriter struct {
	mutate func() error
}

func (writer *mutateStageOnceWriter) Write(content []byte) (int, error) {
	if writer.mutate != nil {
		if err := writer.mutate(); err != nil {
			return 0, err
		}
		writer.mutate = nil
	}
	return len(content), nil
}

func TestInstanceStageRejectsWrongAuthorityAndUnsafeTree(t *testing.T) {
	bounds := InstanceArchiveBounds{MaxEntries: 30, MaxTreeBytes: 1024, MaxPlaintextBytes: 16 << 10}
	origin := t.TempDir()
	directory, err := os.Open(origin)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	var stat unix.Stat_t
	if err := unix.Fstat(int(directory.Fd()), &stat); err != nil {
		t.Fatal(err)
	}
	if stage, err := OpenInstanceStage(t.Context(), directory, uint64(stat.Dev), stat.Ino+1, bounds); err == nil {
		_ = stage.Close()
		t.Fatal("accepted directory with wrong inode")
	}

	stage := openTestInstanceStage(t, origin, bounds)
	if err := os.Mkdir(filepath.Join(origin, "dump"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(origin, "dump", "unexpected-link")); err != nil {
		t.Fatal(err)
	}
	var result bytes.Buffer
	format := backupobject.SourceFormatMySQLInstance
	if _, err := stage.Capture(t.Context(), &result, format); err == nil || result.Len() != 0 {
		t.Fatalf("unsafe stage result: %d bytes, error %v", result.Len(), err)
	}
	if err := os.Remove(filepath.Join(origin, "dump", "unexpected-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(origin, "dump", "@.json"), []byte(strings.Repeat("x", 1025)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := stage.Capture(t.Context(), &result, format); err == nil || result.Len() != 0 {
		t.Fatalf("oversized stage result: %d bytes, error %v", result.Len(), err)
	}
}

func openTestInstanceStage(t *testing.T, name string, bounds InstanceArchiveBounds) *InstanceStage {
	t.Helper()
	directory, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	var stat unix.Stat_t
	if err := unix.Fstat(int(directory.Fd()), &stat); err != nil {
		t.Fatal(err)
	}
	stage, err := OpenInstanceStage(t.Context(), directory, uint64(stat.Dev), stat.Ino, bounds)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stage.Close() })
	return stage
}
