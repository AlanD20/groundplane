package backupvolume

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"testing"
)

func TestExtendedArchiveKeepsVolumeBoundsAndClosesEachContentReader(t *testing.T) {
	const entryCount = MaxEntries + 32
	limits := ArchiveLimits{MaxEntries: entryCount, MaxSourceBytes: 4 << 20}
	entries := make([]Entry, 1, entryCount)
	entries[0] = Entry{Path: []byte("."), Kind: EntryDirectory, Mode: 0o700}
	for i := 1; i < entryCount; i++ {
		entries = append(entries, Entry{
			Path: []byte(fmt.Sprintf("member-%05d", i)), Kind: EntryRegular, Mode: 0o600,
			SizeBytes: 1, ContentSHA256: sha256.Sum256([]byte("X")),
		})
	}
	active, closed := 0, 0
	open := func(_ int, _ Entry) (io.ReadCloser, error) {
		if active != 0 {
			t.Fatal("second content stream opened before its predecessor closed")
		}
		active++
		return &archiveReaderWithClose{
			Reader: bytes.NewReader([]byte("X")),
			close: func() {
				active--
				closed++
			},
		}, nil
	}
	manifest := func(ordinal uint64, _ Entry) ([]byte, error) {
		return binary.BigEndian.AppendUint64(nil, ordinal), nil
	}
	var data bytes.Buffer
	evidence, err := limits.Write(t.Context(), &data, entries, open, manifest)
	if err != nil || active != 0 || closed != entryCount-1 {
		t.Fatalf("extended write left %d active and %d closed, error %v", active, closed, err)
	}
	if err := evidence.Validate(); err == nil {
		t.Fatal("ordinary Volume evidence accepted more than its default entry count")
	}
	archive, err := limits.ValidateArchive(t.Context(), bytes.NewReader(data.Bytes()), manifest, evidence)
	if err != nil || len(archive.Entries) != entryCount || archive.Evidence != evidence {
		t.Fatalf("verified %d entries with evidence %+v and error %v", len(archive.Entries), archive.Evidence, err)
	}
	limits.MaxSourceBytes = evidence.Source.SizeBytes - 1
	if _, err := limits.ValidateArchive(t.Context(), bytes.NewReader(data.Bytes()), manifest, evidence); err == nil {
		t.Fatal("extended archive verification accepted a source beyond the accepted byte bound")
	}
}

type archiveReaderWithClose struct {
	io.Reader
	close func()
}

func (reader *archiveReaderWithClose) Close() error {
	reader.close()
	return nil
}
