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

func inspectUnsealedPostgresReplicationSourceTLSRetirement(
	ctx context.Context,
	input PostgresReplicationSourceTLSRetirementInput,
	intent postgresReplicationSourceFileIntent,
	previous backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant,
	inspectSQL func(context.Context) error,
) (PostgresReplicationSourceFileCustody, string, error) {
	dir, err := openPostgresReplicationSourceData(input.Scope)
	if err != nil {
		return PostgresReplicationSourceFileCustody{}, "", err
	}
	defer dir.Close()
	plan := postgresSourceTLSRetirement{intent: intent, input: input, grant: previous, uid: 70, gid: 70}
	return plan.observeUnsealed(ctx, dir, postgresReplicationSourceDirectory(input.Scope.Attempt.ID), inspectSQL)
}

func (plan postgresSourceTLSRetirement) observeUnsealed(ctx context.Context, dir *os.File, active string,
	inspectSQL func(context.Context) error,
) (PostgresReplicationSourceFileCustody, string, error) {
	var zero PostgresReplicationSourceFileCustody
	if ctx.Err() != nil || !plan.grant.Replay || time.Now().Before(plan.grant.ExpiresAt) {
		return zero, "", invalidReplicationProbe()
	}
	journal, err := openPostgresReplicationSourceJournal(dir, active)
	if err != nil {
		return zero, "", err
	}
	defer journal.Close()
	// Both retirement and its replay take this journal's exclusive lock
	// before sealing or renaming. Readback keeps prior effects drained even
	// if the previous Agent was paused just before its last expiry check.
	if unix.Flock(int(journal.Fd()), unix.LOCK_SH|unix.LOCK_NB) != nil {
		return zero, "", invalidReplicationProbe()
	}
	inspect := func() (PostgresReplicationSourceFileCustody, string, error) {
		if ctx.Err() != nil || !plan.exactUnsealedJournal(dir, journal, active) {
			return zero, "", invalidReplicationProbe()
		}
		files, err := plan.inspectActiveJournal(ctx, dir, active, false)
		if err != nil {
			return zero, "", err
		}
		entries, err := plan.inventoryForCustody(journal, files)
		if err != nil || !plan.exactUnsealedJournal(dir, journal, active) {
			return zero, "", invalidReplicationProbe()
		}
		digest, err := postgresSourceRetirementInventoryDigest(entries)
		if err != nil {
			return zero, "", err
		}
		return files, digest, nil
	}
	before, beforeDigest, err := inspect()
	if err != nil {
		return zero, "", err
	}
	if err := inspectSQL(ctx); err != nil {
		return zero, "", err
	}
	after, afterDigest, err := inspect()
	if err != nil || before != after || afterDigest != beforeDigest {
		return zero, "", invalidReplicationProbe()
	}
	return after, afterDigest, nil
}

func (plan postgresSourceTLSRetirement) exactUnsealedJournal(dir, journal *os.File, active string) bool {
	name, err := selectPostgresReplicationWALJournal(dir, active, active+"-retired")
	if err != nil || name != active ||
		!matchesPostgresReplicationSourceJournalAt(dir, active, plan.input.Reload.FilesRestored.Journal) {
		return false
	}
	var stat unix.Stat_t
	return errors.Is(unix.Fstatat(int(journal.Fd()), postgresReplicationSourceTLSRetirementMarker, &stat,
		unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT)
}
