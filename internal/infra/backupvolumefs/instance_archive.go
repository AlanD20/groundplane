package backupvolumefs

import (
	"context"
	"encoding/binary"
	"io"

	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupvolume"
)

// InstanceArchiveBounds are supplied by the accepted operation. Tree bytes are
// the sum of regular-file lengths, excluding canonical TAR framing.
type InstanceArchiveBounds struct {
	MaxEntries        uint64
	MaxTreeBytes      uint64
	MaxPlaintextBytes uint64
}

func (bounds InstanceArchiveBounds) archiveLimits() (backupvolume.ArchiveLimits, error) {
	if bounds.MaxTreeBytes == 0 || bounds.MaxTreeBytes >= bounds.MaxPlaintextBytes ||
		bounds.MaxPlaintextBytes > backupformat.MaxAgeSourceBytes {
		return backupvolume.ArchiveLimits{}, invalidInstanceShape("database instance archive bounds are invalid")
	}
	limits := backupvolume.ArchiveLimits{MaxEntries: bounds.MaxEntries, MaxSourceBytes: bounds.MaxPlaintextBytes}
	return limits, limits.Validate()
}

type InstanceTarEvidence struct {
	Archive       backupvolume.ArtifactEvidence
	TreeSizeBytes uint64
}

// InspectInstanceArchive authenticates the canonical bytes and measures engine
// layout and file inventory against independently sealed evidence. The owner
// holds the source immutably open through inspection and subsequent use.
func InspectInstanceArchive(
	ctx context.Context,
	source io.ReaderAt,
	format backupobject.SourceFormat,
	bounds InstanceArchiveBounds,
	expected InstanceTarEvidence,
) (backupvolume.ValidatedArchive, error) {
	if ctx == nil || source == nil || !format.IsInstance() {
		return backupvolume.ValidatedArchive{}, invalidInstanceShape("database instance archive input is invalid")
	}
	if err := ctx.Err(); err != nil {
		return backupvolume.ValidatedArchive{}, err
	}
	limits, err := bounds.archiveLimits()
	if err != nil {
		return backupvolume.ValidatedArchive{}, err
	}
	if err := limits.ValidateEvidence(expected.Archive); err != nil {
		return backupvolume.ValidatedArchive{}, err
	}
	if expected.TreeSizeBytes == 0 || expected.TreeSizeBytes > bounds.MaxTreeBytes ||
		expected.TreeSizeBytes >= expected.Archive.Source.SizeBytes {
		return backupvolume.ValidatedArchive{}, invalidInstanceShape("database instance archive tree size is invalid")
	}

	length := int64(expected.Archive.Source.SizeBytes)
	var extra [1]byte
	count, endErr := source.ReadAt(extra[:], length)
	if count != 0 || endErr != io.EOF {
		return backupvolume.ValidatedArchive{}, invalidInstanceShape("database instance archive has trailing bytes")
	}
	archive, err := limits.ValidateArchive(ctx, io.NewSectionReader(source, 0, length),
		instanceManifestEncoder(format), expected.Archive)
	if err != nil {
		return backupvolume.ValidatedArchive{}, err
	}
	if err := VerifyInstanceArchiveShape(ctx, format, archive.Entries); err != nil {
		return backupvolume.ValidatedArchive{}, err
	}
	var measured uint64
	for _, entry := range archive.Entries {
		if entry.SizeBytes > expected.TreeSizeBytes-measured {
			return backupvolume.ValidatedArchive{}, invalidInstanceShape("database instance archive tree size changed")
		}
		measured += entry.SizeBytes
	}
	if measured != expected.TreeSizeBytes {
		return backupvolume.ValidatedArchive{}, invalidInstanceShape("database instance archive tree size changed")
	}
	return archive, nil
}

// The v1 manifest entry binds the engine, one-based ordinal, path, kind, Unix
// ownership, permission bits, length, and content digest. Integers and the
// length prefixes for engine and path are unsigned big endian. The engine is
// part of every entry so evidence cannot be reused under another format.
func instanceManifestEncoder(format backupobject.SourceFormat) backupvolume.ArchiveManifestEntry {
	buffer := make([]byte, 0, backupvolume.MaxPathBytes+160)
	return func(ordinal uint64, entry backupvolume.Entry) ([]byte, error) {
		encoded := append(buffer[:0], "groundplane.instance.archive-entry.v1\x00"...)
		encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(format)))
		encoded = append(encoded, format...)
		encoded = binary.BigEndian.AppendUint64(encoded, ordinal)
		encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(entry.Path)))
		encoded = append(encoded, entry.Path...)
		encoded = append(encoded, byte(entry.Kind))
		encoded = binary.BigEndian.AppendUint32(encoded, entry.UID)
		encoded = binary.BigEndian.AppendUint32(encoded, entry.GID)
		encoded = binary.BigEndian.AppendUint32(encoded, entry.Mode)
		encoded = binary.BigEndian.AppendUint64(encoded, entry.SizeBytes)
		return append(encoded, entry.ContentSHA256[:]...), nil
	}
}
