//go:build linux

package composehelper

import (
	"context"
	"errors"
	"io"
	"os"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

func restorePostgresReplicationWALFiles(ctx context.Context, scope PostgresReplicationSlotInput,
	install backingchange.PostgresReplicationWALInstallGrant, undo backingchange.PostgresReplicationWALUndoGrant,
	confirm func(context.Context) error,
) error {
	dir, parent, err := openPostgresReplicationSourceDataAndParent(scope)
	if err != nil {
		return err
	}
	defer dir.Close()
	defer parent.Close()
	return restorePostgresReplicationWALAt(
		ctx,
		dir,
		parent,
		postgresReplicationWALFilePlanFor(scope, install),
		install,
		undo,
		confirm,
		postgresReplicationWALFileOwner{uid: 70, gid: 70},
	)
}

type postgresReplicationWALFileOwner struct {
	uid, gid               uint32
	journalUID, journalGID uint32
}

func restorePostgresReplicationWALAt(ctx context.Context, dir, parent *os.File, plan postgresReplicationWALFilePlan,
	install backingchange.PostgresReplicationWALInstallGrant, undo backingchange.PostgresReplicationWALUndoGrant,
	confirm func(context.Context) error, owner postgresReplicationWALFileOwner,
) error {
	expected := undo.Observation.Custody
	if undo.Replay || expected.State != PostgresReplicationWALPublished || !time.Now().Before(undo.ExpiresAt) {
		return invalidReplicationProbe()
	}
	journal, err := openPostgresReplicationSourceJournal(parent, plan.journalName())
	if err != nil {
		return err
	}
	defer journal.Close()
	if !validPostgresReplicationSourceJournal(journal, owner.journalUID, owner.journalGID) ||
		unix.Flock(int(journal.Fd()), unix.LOCK_EX|unix.LOCK_NB) != nil {
		return invalidReplicationProbe()
	}
	if err := confirm(ctx); err != nil {
		return err
	}
	actual, err := inspectPostgresReplicationWALAt(
		dir, parent,
		plan,
		install,
		owner.uid,
		owner.gid,
		owner.journalUID,
		owner.journalGID,
	)
	if err != nil || actual != expected || ctx.Err() != nil || !time.Now().Before(undo.ExpiresAt) {
		return errors.Join(err, invalidReplicationProbe())
	}
	return exchangePostgresReplicationWALFiles(dir, parent, journal, plan, expected.NextFile, expected.PriorFile)
}

func inspectRestoredPostgresReplicationWALFiles(scope PostgresReplicationSlotInput,
	install backingchange.PostgresReplicationWALInstallGrant, undo backingchange.PostgresReplicationWALUndoGrant,
) (bool, error) {
	dir, parent, err := openPostgresReplicationSourceDataAndParent(scope)
	if err != nil {
		return false, err
	}
	defer dir.Close()
	defer parent.Close()
	journal, err := openRetiringPostgresReplicationWALJournal(
		dir,
		parent,
		postgresReplicationWALFilePlanFor(scope, install),
		undo.Observation.Custody,
		postgresReplicationWALFileOwner{uid: 70, gid: 70},
	)
	if err != nil {
		return false, err
	}
	if journal.file == nil {
		return true, nil
	}
	return false, journal.file.Close()
}

func reclaimPostgresReplicationWALFiles(ctx context.Context, scope PostgresReplicationSlotInput,
	install backingchange.PostgresReplicationWALInstallGrant, undo backingchange.PostgresReplicationWALUndoGrant,
	confirm func(context.Context) error,
) error {
	dir, parent, err := openPostgresReplicationSourceDataAndParent(scope)
	if err != nil {
		return err
	}
	defer dir.Close()
	defer parent.Close()
	return reclaimPostgresReplicationWALAt(
		ctx,
		dir,
		parent,
		postgresReplicationWALFilePlanFor(scope, install),
		undo,
		confirm,
		postgresReplicationWALFileOwner{uid: 70, gid: 70},
	)
}

type retiringPostgresReplicationWALJournal struct {
	file   *os.File
	name   string
	intent bool
	next   bool
}

func openRetiringPostgresReplicationWALJournal(dir, parent *os.File, plan postgresReplicationWALFilePlan,
	expected PostgresReplicationWALFileCustody, owner postgresReplicationWALFileOwner,
) (retiringPostgresReplicationWALJournal, error) {
	var zero retiringPostgresReplicationWALJournal
	raw, active, err := inspectPostgresReplicationOwnedFile(dir, postgresReplicationAuto, owner.uid, owner.gid, true)
	defer clear(raw)
	if err != nil || active != expected.PriorFile || postgresReplicationFileSHA(raw) != plan.PriorAuto {
		return zero, errors.Join(err, invalidReplicationProbe())
	}
	activeJournal, retiredJournal := plan.journalName(), plan.journalName()+"-retired"
	name, err := selectPostgresReplicationWALJournal(parent, activeJournal, retiredJournal)
	if err != nil || name == "" {
		return zero, err
	}
	if expected.State == PostgresReplicationWALOriginal {
		return zero, invalidReplicationProbe()
	}
	journal, err := openPostgresReplicationSourceJournal(parent, name)
	if err != nil {
		return zero, err
	}
	state, err := inspectRetiringPostgresReplicationWALJournal(parent, journal, name, plan, expected, owner)
	if err != nil {
		return zero, errors.Join(err, journal.Close())
	}
	return state, nil
}

func selectPostgresReplicationWALJournal(dir *os.File, active, retired string) (string, error) {
	var found string
	for _, name := range []string{active, retired} {
		var stat unix.Stat_t
		err := unix.Fstatat(int(dir.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil || stat.Mode&unix.S_IFMT != unix.S_IFDIR || found != "" {
			return "", errors.Join(err, invalidReplicationProbe())
		}
		found = name
	}
	return found, nil
}

func inspectRetiringPostgresReplicationWALJournal(
	dir, journal *os.File,
	name string,
	plan postgresReplicationWALFilePlan,
	expected PostgresReplicationWALFileCustody,
	owner postgresReplicationWALFileOwner,
) (retiringPostgresReplicationWALJournal, error) {
	var zero retiringPostgresReplicationWALJournal
	if !validPostgresReplicationSourceJournal(journal, owner.journalUID, owner.journalGID) ||
		!linkedPostgresReplicationWALJournal(dir, name, journal) {
		return zero, invalidReplicationProbe()
	}
	names, err := journal.Readdirnames(3)
	if err != nil && !errors.Is(err, io.EOF) {
		return zero, err
	}
	state := retiringPostgresReplicationWALJournal{file: journal, name: name}
	for _, filename := range names {
		switch filename {
		case postgresReplicationSourceIntent:
			state.intent = true
		case postgresReplicationAuto:
			state.next = true
		default:
			return zero, invalidReplicationProbe()
		}
	}
	if state.next && !state.intent || name == plan.journalName() && (!state.intent || !state.next) {
		return zero, invalidReplicationProbe()
	}
	if state.intent {
		record, err := readPostgresReplicationSourceRecord[postgresReplicationWALFileJournal](
			journal, postgresReplicationSourceIntent, owner.journalUID, owner.journalGID,
		)
		if err != nil || record.Plan != plan || record.PriorFile != expected.PriorFile ||
			record.NextFile != expected.NextFile || record.StagedAt != expected.StagedAt {
			return zero, errors.Join(err, invalidReplicationProbe())
		}
	}
	if state.next {
		raw, got, err := inspectPostgresReplicationOwnedFile(
			journal,
			postgresReplicationAuto,
			owner.uid,
			owner.gid,
			true,
		)
		defer clear(raw)
		if err != nil || got != expected.NextFile || postgresReplicationFileSHA(raw) != plan.NextAuto {
			return zero, errors.Join(err, invalidReplicationProbe())
		}
	}
	return state, nil
}

func reclaimPostgresReplicationWALAt(ctx context.Context, dir, parent *os.File, plan postgresReplicationWALFilePlan,
	undo backingchange.PostgresReplicationWALUndoGrant, confirm func(context.Context) error,
	owner postgresReplicationWALFileOwner,
) error {
	before := time.Now().Before(undo.ExpiresAt)
	if ctx.Err() != nil || undo.Replay && before || !undo.Replay && !before {
		return invalidReplicationProbe()
	}
	expected := undo.Observation.Custody
	state, err := openRetiringPostgresReplicationWALJournal(dir, parent, plan, expected, owner)
	if err != nil || state.file == nil {
		return err
	}
	journal := state.file
	defer journal.Close()
	if err := unix.Flock(int(journal.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return invalidReplicationProbe()
	}
	if err := confirm(ctx); err != nil {
		return err
	}
	if ctx.Err() != nil || !linkedPostgresReplicationWALJournal(parent, state.name, journal) ||
		!linkedPostgresReplicationWALFile(dir, expected.PriorFile) {
		return invalidReplicationProbe()
	}
	if state.name == plan.journalName() {
		retired := state.name + "-retired"
		fd := int(parent.Fd())
		if err := unix.Renameat2(fd, state.name, fd, retired, unix.RENAME_NOREPLACE); err != nil {
			return err
		}
		state.name = retired
	}
	if err := parent.Sync(); err != nil {
		return err
	}
	return removeRetiredPostgresReplicationWALJournal(ctx, parent, state, expected)
}

func removeRetiredPostgresReplicationWALJournal(ctx context.Context, dir *os.File,
	state retiringPostgresReplicationWALJournal, expected PostgresReplicationWALFileCustody,
) error {
	journal := state.file
	if ctx.Err() != nil || !linkedPostgresReplicationWALJournal(dir, state.name, journal) {
		return invalidReplicationProbe()
	}
	if state.next {
		if !linkedPostgresReplicationWALFile(journal, expected.NextFile) {
			return invalidReplicationProbe()
		}
		if err := unix.Unlinkat(int(journal.Fd()), postgresReplicationAuto, 0); err != nil {
			return err
		}
		if err := journal.Sync(); err != nil {
			return err
		}
	}
	if state.intent {
		if err := unix.Unlinkat(int(journal.Fd()), postgresReplicationSourceIntent, 0); err != nil {
			return err
		}
		if err := journal.Sync(); err != nil {
			return err
		}
	}
	if ctx.Err() != nil || !linkedPostgresReplicationWALJournal(dir, state.name, journal) {
		return invalidReplicationProbe()
	}
	if err := unix.Unlinkat(int(dir.Fd()), state.name, unix.AT_REMOVEDIR); err != nil {
		return err
	}
	return dir.Sync()
}
