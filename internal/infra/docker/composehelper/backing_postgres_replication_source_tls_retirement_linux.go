//go:build linux

package composehelper

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

const postgresReplicationSourceTLSRetirementMarker = "retire.json"

type postgresSourceTLSRetirement struct {
	intent   postgresReplicationSourceFileIntent
	input    PostgresReplicationSourceTLSRetirementInput
	grant    backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant
	uid, gid uint32
}

func retirePostgresReplicationSourceTLS(
	ctx context.Context,
	input PostgresReplicationSourceTLSRetirementInput,
	intent postgresReplicationSourceFileIntent,
	grant backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant,
	attest func(context.Context) error,
) error {
	dir, err := openPostgresReplicationSourceData(input.Scope)
	if err != nil {
		return err
	}
	defer dir.Close()
	plan := postgresSourceTLSRetirement{intent: intent, input: input, grant: grant, uid: 70, gid: 70}
	return plan.retire(ctx, dir, postgresReplicationSourceDirectory(input.Scope.Attempt.ID), attest)
}

func confirmPostgresReplicationSourceTLSRetired(input PostgresReplicationSourceTLSRetirementInput,
	intent postgresReplicationSourceFileIntent,
) error {
	dir, err := openPostgresReplicationSourceData(input.Scope)
	if err != nil {
		return err
	}
	defer dir.Close()
	plan := postgresSourceTLSRetirement{intent: intent, input: input, uid: 70, gid: 70}
	return plan.confirmAbsent(dir, postgresReplicationSourceDirectory(input.Scope.Attempt.ID))
}

func (plan postgresSourceTLSRetirement) confirmAbsent(dir *os.File, active string) error {
	if err := plan.inspectOriginalConfigs(dir); err != nil {
		return err
	}
	name, err := selectPostgresReplicationWALJournal(dir, active, active+"-retired")
	if err != nil || name != "" {
		return invalidReplicationProbe()
	}
	return nil
}

func (plan postgresSourceTLSRetirement) inspectOriginalConfigs(dir *os.File) error {
	want := plan.input.Reload.FilesRestored
	current, err := inspectPostgresReplicationOriginalConfigs(dir, plan.intent, plan.uid, plan.gid)
	if err != nil || current.HBA.Prior != want.ActiveHBA || current.Auto.Prior != want.ActiveAuto {
		return invalidReplicationProbe()
	}
	return nil
}

func (plan postgresSourceTLSRetirement) retire(ctx context.Context, dir *os.File, active string,
	attest func(context.Context) error,
) error {
	if err := plan.inspectOriginalConfigs(dir); err != nil {
		return err
	}
	retired := active + "-retired"
	name, err := selectPostgresReplicationWALJournal(dir, active, retired)
	if err != nil {
		return err
	}
	wanted := plan.input.Reload.FilesRestored.Journal
	if name == "" {
		if !wanted.Valid() || plan.grant.Replay {
			return ctx.Err()
		}
		return invalidReplicationProbe()
	}
	if !wanted.Valid() || name == retired && !plan.grant.Replay {
		return invalidReplicationProbe()
	}
	journal, err := openPostgresReplicationSourceJournal(dir, name)
	if err != nil {
		return err
	}
	defer journal.Close()
	if unix.Flock(int(journal.Fd()), unix.LOCK_EX|unix.LOCK_NB) != nil ||
		!matchesPostgresReplicationSourceJournalAt(dir, name, wanted) {
		return invalidReplicationProbe()
	}
	if name == active {
		if err := plan.sealAndRename(ctx, dir, journal, active, retired, attest); err != nil {
			return err
		}
	}
	return plan.reclaim(ctx, dir, journal, retired, attest)
}

func (plan postgresSourceTLSRetirement) sealAndRename(
	ctx context.Context,
	dir, journal *os.File,
	active, retired string,
	attest func(context.Context) error,
) error {
	restored := plan.input.Reload.FilesRestored
	actual, err := plan.inspectActiveJournal(ctx, dir, active, plan.grant.Replay)
	if err != nil {
		return err
	}
	if err := attest(ctx); err != nil {
		return err
	}
	if !plan.grant.Replay {
		if err := plan.seal(ctx, journal, actual); err != nil {
			return err
		}
	}
	seal, _, err := plan.readSeal(journal)
	if err != nil || !seal.Journal.Valid() {
		return invalidReplicationProbe()
	}
	if _, err := plan.checkInventory(journal, seal, false); err != nil {
		return err
	}
	if err := plan.inspectOriginalConfigs(dir); err != nil {
		return err
	}
	if ctx.Err() != nil ||
		!matchesPostgresReplicationSourceJournalAt(dir, active, restored.Journal) ||
		!plan.grant.Replay && !time.Now().Before(plan.grant.ExpiresAt) {
		return invalidReplicationProbe()
	}
	if err := unix.Renameat2(int(dir.Fd()), active, int(dir.Fd()), retired, unix.RENAME_NOREPLACE); err != nil {
		return invalidReplicationProbe()
	}
	return dir.Sync()
}

func (plan postgresSourceTLSRetirement) inspectActiveJournal(ctx context.Context, dir *os.File, active string,
	allowRetirementMarker bool,
) (PostgresReplicationSourceFileCustody, error) {
	var zero PostgresReplicationSourceFileCustody
	restored := plan.input.Reload.FilesRestored
	undo := plan.input.FileUndo
	readback := postgresReplicationSourceOriginalUndoReadback(plan.input.Install, undo)
	if plan.input.Continuation != nil {
		var marker postgresSourceUndoMarker
		readback = postgresReplicationSourceContinuationReadback(
			plan.input.Install,
			undo,
			plan.input.Continuation,
			&marker,
		)
		inspectMarkers := readback.inspectJournal
		readback.inspectJournal = func(journal *os.File, hasUndo, hasContinuations bool) error {
			if err := inspectMarkers(journal, hasUndo, hasContinuations); err != nil || !marker.file.Valid() {
				return invalidReplicationProbe()
			}
			return nil
		}
	}
	readback.allowRetirementMarker = allowRetirementMarker
	actual, err := inspectPostgresReplicationSourceAtWithUndo(ctx, dir, active, plan.intent, plan.input.Manifest,
		nil, plan.input.Install, &readback, plan.uid, plan.gid)
	if err != nil || actual.State != PostgresReplicationSourceStaged || actual.Journal != restored.Journal ||
		actual.HBA.Prior != restored.ActiveHBA || actual.Auto.Prior != restored.ActiveAuto || actual.TLSFiles != restored.TLSFiles {
		return zero, invalidReplicationProbe()
	}
	return actual, nil
}

func (plan postgresSourceTLSRetirement) reclaim(ctx context.Context, dir, journal *os.File, retired string,
	attest func(context.Context) error,
) error {
	if err := attest(ctx); err != nil {
		return err
	}
	if err := plan.inspectOriginalConfigs(dir); err != nil {
		return err
	}
	expected := plan.input.Reload.FilesRestored.Journal
	uid, gid := uint32(os.Geteuid()), uint32(os.Getegid())
	owner, err := postgresReplicationSourceJournalIdentity(journal, uid, gid)
	rootOwned := err == nil && owner == expected
	if !rootOwned {
		owner, err = postgresReplicationSourceJournalIdentity(journal, plan.uid, plan.gid)
	}
	if err != nil || owner != expected || !matchesPostgresReplicationSourceJournalAt(dir, retired, expected) {
		return invalidReplicationProbe()
	}
	seal, sealID, err := plan.readSeal(journal)
	if err != nil {
		return err
	}
	if !sealID.Valid() {
		names, err := postgresSourceRetirementNames(journal)
		if err != nil || !rootOwned || len(names) != 0 {
			return invalidReplicationProbe()
		}
	} else {
		if !rootOwned {
			if err := unix.Fchown(int(journal.Fd()), int(uid), int(gid)); err != nil {
				return err
			}
			if err := journal.Sync(); err != nil {
				return err
			}
		}
		if err := plan.removeInventory(ctx, journal, seal, sealID); err != nil {
			return err
		}
	}
	if ctx.Err() != nil || !matchesPostgresReplicationSourceJournalAt(dir, retired, expected) {
		return invalidReplicationProbe()
	}
	if err := unix.Unlinkat(int(dir.Fd()), retired, unix.AT_REMOVEDIR); err != nil {
		return errors.Join(err, invalidReplicationProbe())
	}
	return dir.Sync()
}
