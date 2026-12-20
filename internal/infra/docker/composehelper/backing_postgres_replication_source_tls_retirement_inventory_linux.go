//go:build linux

package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"golang.org/x/sys/unix"
)

type postgresSourceTLSRetirementSeal struct {
	Journal              backingchange.PostgresStorageIdentity `json:"journal"`
	GrantRevision        int64                                 `json:"grant_revision"`
	RoleRetiredRevision  int64                                 `json:"role_retired_revision"`
	RoleRetiredEvidence  workexecution.Input                   `json:"role_retired_evidence"`
	UndoRevision         int64                                 `json:"undo_revision"`
	ContinuationRevision int64                                 `json:"continuation_revision,omitempty"`
	RetryRevision        int64                                 `json:"retry_revision,omitempty"`
	RetryEvidence        workexecution.Input                   `json:"retry_evidence,omitzero"`
	RecordedAt           time.Time                             `json:"recorded_at"`
	Entries              []postgresReplicationRetirementFile   `json:"entries"`
}

type postgresReplicationRetirementFile struct {
	Name           string                                `json:"name"`
	File           backingchange.PostgresStorageIdentity `json:"file"`
	SHA            string                                `json:"sha,omitempty"`
	ChangedSeconds int64                                 `json:"changed_seconds,omitempty"`
	ChangedNanos   int64                                 `json:"changed_nanos,omitempty"`
}

func (plan postgresSourceTLSRetirement) seal(ctx context.Context, journal *os.File,
	files PostgresReplicationSourceFileCustody,
) error {
	entries, err := plan.inventoryForCustody(journal, files)
	if err != nil {
		return err
	}
	restored, grant := plan.input.Reload.FilesRestored, plan.grant
	if grant.Retry != nil {
		digest, err := postgresSourceRetirementInventoryDigest(entries)
		if err != nil || grant.Retry.Files != files || grant.Retry.JournalInventorySHA256 != digest {
			return invalidReplicationProbe()
		}
	}
	seal := postgresSourceTLSRetirementSeal{Journal: restored.Journal, GrantRevision: grant.Revision,
		RoleRetiredRevision: grant.RoleRetiredRevision, RoleRetiredEvidence: grant.RoleRetiredEvidence,
		UndoRevision: restored.UndoRevision, ContinuationRevision: restored.ContinuationRevision,
		RetryRevision: grant.RetryRevision, RetryEvidence: grant.RetryEvidence,
		RecordedAt: time.Now().UTC(), Entries: entries}
	raw, err := json.Marshal(seal)
	if err != nil || len(raw) > postgresReplicationConfigLimit {
		return invalidReplicationProbe()
	}
	return publishPostgresReplicationSourceSealedRecord(
		ctx,
		journal,
		postgresReplicationSourceTLSRetirementMarker,
		raw,
		grant.ExpiresAt,
	)
}

func (plan postgresSourceTLSRetirement) inventoryForCustody(
	journal *os.File,
	files PostgresReplicationSourceFileCustody,
) ([]postgresReplicationRetirementFile, error) {
	entries, err := plan.inventory(journal)
	if err != nil {
		return nil, err
	}
	expected := map[string]backingchange.PostgresStorageIdentity{
		postgresReplicationHBA: files.HBA.Next, postgresReplicationAuto: files.Auto.Next,
	}
	hashes := map[string]string{
		postgresReplicationHBA: plan.intent.NextHBA, postgresReplicationAuto: plan.intent.NextAuto,
	}
	for index, name := range postgresReplicationSourceTLSFiles {
		expected[name] = files.TLSFiles[index]
		hashes[name] = plan.input.Manifest.TLSFiles[index]
	}
	for _, entry := range entries {
		if wanted, found := expected[entry.Name]; found {
			if entry.File != wanted || entry.SHA != hashes[entry.Name] {
				return nil, invalidReplicationProbe()
			}
			delete(expected, entry.Name)
		}
	}
	if len(expected) != 0 {
		return nil, invalidReplicationProbe()
	}
	return entries, nil
}

func postgresSourceRetirementInventoryDigest(entries []postgresReplicationRetirementFile) (string, error) {
	raw, err := json.Marshal(entries)
	if err != nil || len(raw) > postgresReplicationConfigLimit {
		return "", invalidReplicationProbe()
	}
	return postgresReplicationFileSHA(raw), nil
}

func (plan postgresSourceTLSRetirement) readSeal(journal *os.File,
) (postgresSourceTLSRetirementSeal, backingchange.PostgresStorageIdentity, error) {
	var zero postgresSourceTLSRetirementSeal
	var noIdentity backingchange.PostgresStorageIdentity
	var stat unix.Stat_t
	name := postgresReplicationSourceTLSRetirementMarker
	if err := unix.Fstatat(int(journal.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return zero, noIdentity, nil
		}
		return zero, noIdentity, invalidReplicationProbe()
	}
	raw, identity, err := inspectPostgresReplicationOwnedFile(
		journal,
		name,
		uint32(os.Geteuid()),
		uint32(os.Getegid()),
		false,
	)
	if err != nil || identity.Device != uint64(stat.Dev) || identity.Inode != stat.Ino {
		return zero, noIdentity, invalidReplicationProbe()
	}
	var seal postgresSourceTLSRetirementSeal
	if err := json.Unmarshal(raw, &seal); err != nil {
		return zero, noIdentity, invalidReplicationProbe()
	}
	canonical, err := json.Marshal(seal)
	restored, grant := plan.input.Reload.FilesRestored, plan.grant
	if err != nil || !bytes.Equal(raw, canonical) || seal.Journal != restored.Journal ||
		seal.GrantRevision != grant.Revision || seal.RoleRetiredRevision != grant.RoleRetiredRevision ||
		seal.RoleRetiredEvidence != grant.RoleRetiredEvidence || seal.UndoRevision != restored.UndoRevision ||
		seal.ContinuationRevision != restored.ContinuationRevision || seal.RetryRevision != grant.RetryRevision ||
		seal.RetryEvidence != grant.RetryEvidence || seal.RecordedAt.Before(grant.AdmittedAt) ||
		!seal.RecordedAt.Before(grant.ExpiresAt) || seal.RecordedAt.After(time.Now()) {
		return zero, noIdentity, invalidReplicationProbe()
	}
	return seal, identity, nil
}

func postgresSourceRetirementNames(dir *os.File) ([]string, error) {
	read, err := openPostgresReplicationSourceJournal(dir, ".")
	if err != nil {
		return nil, err
	}
	defer read.Close()
	// Each stored entry has a name, inode, device, and a SHA-256 digest.
	// No legitimate published inventory can describe more than this.
	const maxNames = postgresReplicationConfigLimit / 64
	names, err := read.Readdirnames(maxNames)
	if err != nil && !errors.Is(err, io.EOF) || len(names) == maxNames {
		return nil, invalidReplicationProbe()
	}
	slices.Sort(names)
	return names, nil
}

func (plan postgresSourceTLSRetirement) inventory(journal *os.File) ([]postgresReplicationRetirementFile, error) {
	names, err := postgresSourceRetirementNames(journal)
	if err != nil {
		return nil, err
	}
	var entries []postgresReplicationRetirementFile
	for _, name := range names {
		switch name {
		case postgresReplicationSourceTLSRetirementMarker:
			// The seal is verified independently and removed last.
		case postgresReplicationSourceContinuations:
			children, err := plan.continuationInventory(journal)
			if err != nil {
				return nil, err
			}
			entries = append(entries, children...)
		default:
			entry, err := plan.inspectEntry(journal, name, "")
			if err != nil {
				return nil, err
			}
			entries = append(entries, entry)
		}
	}
	return entries, nil
}

func (plan postgresSourceTLSRetirement) continuationInventory(
	journal *os.File,
) ([]postgresReplicationRetirementFile, error) {
	dir, err := openPostgresSourceContinuationDirectory(journal)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	identity, err := postgresReplicationSourceJournalIdentity(dir, uint32(os.Geteuid()), uint32(os.Getegid()))
	if err != nil {
		return nil, err
	}
	names, err := postgresSourceRetirementNames(dir)
	if err != nil {
		return nil, err
	}
	entries := []postgresReplicationRetirementFile{{Name: postgresReplicationSourceContinuations, File: identity}}
	for _, name := range names {
		digits, ok := strings.CutSuffix(name, ".json")
		revision, parseErr := strconv.ParseInt(digits, 10, 64)
		restored := plan.input.Reload.FilesRestored
		if !ok || parseErr != nil || name != postgresSourceContinuationMarkerName(revision) ||
			revision <= restored.UndoRevision || revision > restored.ContinuationRevision {
			return nil, invalidReplicationProbe()
		}
		marker, intent, err := inspectPostgresSourceContinuationMarker(dir, revision)
		if err != nil || !marker.file.Valid() || intent.Before.UndoRevision != restored.UndoRevision ||
			intent.Before.Files.Journal != restored.Journal || intent.Before.Files.TLSFiles != restored.TLSFiles {
			return nil, invalidReplicationProbe()
		}
		entry, err := plan.inspectEntry(dir, name, postgresReplicationSourceContinuations)
		if err != nil || entry.File != marker.file {
			return nil, invalidReplicationProbe()
		}
		entries = append(entries, entry)
	}
	if !matchesPostgresReplicationSourceJournalAt(journal, postgresReplicationSourceContinuations, identity) {
		return nil, invalidReplicationProbe()
	}
	return entries, nil
}

func (plan postgresSourceTLSRetirement) inspectEntry(dir *os.File, name, parent string,
) (postgresReplicationRetirementFile, error) {
	var zero postgresReplicationRetirementFile
	uid, gid := uint32(os.Geteuid()), uint32(os.Getegid())
	if parent == "" {
		switch {
		case name == postgresReplicationSourceIntent,
			name == postgresReplicationSourceReceipt,
			name == postgresReplicationSourceUndo:
		case name == postgresReplicationHBA,
			name == postgresReplicationAuto,
			slices.Contains(postgresReplicationSourceTLSFiles[:], name):
			uid, gid = plan.uid, plan.gid
		default:
			return zero, invalidReplicationProbe()
		}
	} else {
		name = parent + "/" + name
	}
	filename := strings.TrimPrefix(name, parent+"/")
	entry, err := inspectPostgresReplicationRetirementFile(
		dir,
		filename,
		plan.input.Reload.FilesRestored.Journal.Device,
		uid,
		gid,
	)
	entry.Name = name
	return entry, err
}

func inspectPostgresReplicationRetirementFile(dir *os.File, name string,
	device uint64, uid, gid uint32,
) (postgresReplicationRetirementFile, error) {
	var zero postgresReplicationRetirementFile
	var before, after unix.Stat_t
	if unix.Fstatat(int(dir.Fd()), name, &before, unix.AT_SYMLINK_NOFOLLOW) != nil {
		return zero, invalidReplicationProbe()
	}
	identity, hash, err := postgresReplicationSourceFileIdentity(dir, name, uid, gid, false)
	if err != nil || identity.Device != device ||
		unix.Fstatat(int(dir.Fd()), name, &after, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		identity.Device != uint64(after.Dev) || identity.Inode != after.Ino ||
		after.Dev != before.Dev || after.Ino != before.Ino || after.Ctim != before.Ctim {
		return zero, invalidReplicationProbe()
	}
	return postgresReplicationRetirementFile{Name: name, File: identity, SHA: hash,
		ChangedSeconds: int64(after.Ctim.Sec), ChangedNanos: int64(after.Ctim.Nsec)}, nil
}

func (plan postgresSourceTLSRetirement) checkInventory(journal *os.File, seal postgresSourceTLSRetirementSeal,
	partial bool,
) ([]postgresReplicationRetirementFile, error) {
	actual, err := plan.inventory(journal)
	if err != nil || !partial && !slices.Equal(actual, seal.Entries) {
		return nil, invalidReplicationProbe()
	}
	if partial {
		expected := make(map[string]postgresReplicationRetirementFile, len(seal.Entries))
		for _, entry := range seal.Entries {
			expected[entry.Name] = entry
		}
		for _, entry := range actual {
			if expected[entry.Name] != entry {
				return nil, invalidReplicationProbe()
			}
		}
	}
	return actual, nil
}

func (plan postgresSourceTLSRetirement) removeInventory(ctx context.Context, journal *os.File,
	seal postgresSourceTLSRetirementSeal, sealID backingchange.PostgresStorageIdentity,
) error {
	entries, err := plan.checkInventory(journal, seal, true)
	if err != nil {
		return err
	}
	var continuationDir backingchange.PostgresStorageIdentity
	for _, entry := range entries {
		if entry.Name == postgresReplicationSourceContinuations {
			continuationDir = entry.File
		}
	}
	for _, entry := range entries {
		if entry.Name == postgresReplicationSourceContinuations {
			continue
		}
		if err := plan.removeEntry(ctx, journal, entry, continuationDir); err != nil {
			return err
		}
	}
	if continuationDir.Valid() {
		if ctx.Err() != nil ||
			!matchesPostgresReplicationSourceJournalAt(
				journal,
				postgresReplicationSourceContinuations,
				continuationDir,
			) ||
			unix.Unlinkat(int(journal.Fd()), postgresReplicationSourceContinuations, unix.AT_REMOVEDIR) != nil ||
			journal.Sync() != nil {
			return invalidReplicationProbe()
		}
	}
	names, err := postgresSourceRetirementNames(journal)
	_, currentSeal, sealErr := plan.readSeal(journal)
	if err != nil || sealErr != nil || currentSeal != sealID || ctx.Err() != nil ||
		!slices.Equal(names, []string{postgresReplicationSourceTLSRetirementMarker}) {
		return invalidReplicationProbe()
	}
	if err := unix.Unlinkat(int(journal.Fd()), postgresReplicationSourceTLSRetirementMarker, 0); err != nil {
		return err
	}
	return journal.Sync()
}

func (plan postgresSourceTLSRetirement) removeEntry(ctx context.Context, journal *os.File,
	entry postgresReplicationRetirementFile, continuationDir backingchange.PostgresStorageIdentity,
) error {
	dir, filename, parent := journal, entry.Name, ""
	if before, after, found := strings.Cut(entry.Name, "/"); found {
		var err error
		dir, err = openPostgresSourceContinuationDirectory(journal)
		if err != nil {
			return err
		}
		defer dir.Close()
		id, err := postgresReplicationSourceJournalIdentity(dir, uint32(os.Geteuid()), uint32(os.Getegid()))
		if err != nil || id != continuationDir ||
			!matchesPostgresReplicationSourceJournalAt(journal, before, continuationDir) {
			return invalidReplicationProbe()
		}
		filename, parent = after, before
	}
	actual, err := plan.inspectEntry(dir, filename, parent)
	if err != nil || actual != entry || ctx.Err() != nil {
		return invalidReplicationProbe()
	}
	if err := unix.Unlinkat(int(dir.Fd()), filename, 0); err != nil {
		return err
	}
	return dir.Sync()
}
