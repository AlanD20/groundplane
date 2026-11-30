package controllerrelease

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"io/fs"
	"os"
	"strconv"
	"syscall"

	"golang.org/x/sys/unix"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
)

const (
	maintenanceSystemdRoot = "/etc/systemd/system"
	maintenanceWants       = "multi-user.target.wants"
)

// InstallMaintenanceRestoreUnit persists and enables an exact restore-only
// unit. The caller owns the supervisor lease and must reload and verify systemd.
func (store *Store) InstallMaintenanceRestoreUnit(ctx context.Context, plan upgrade.MaintenanceJournal) error {
	return store.withMaintenanceRestoreUnit(ctx, plan, true, store.installMaintenanceRestoreUnit)
}

// VerifyMaintenanceRestoreUnit checks persistent files and the pinned release
// without querying or changing the running systemd manager.
func (store *Store) VerifyMaintenanceRestoreUnit(ctx context.Context, plan upgrade.MaintenanceJournal) error {
	return store.withMaintenanceRestoreUnit(ctx, plan, true, store.verifyMaintenanceRestoreUnit)
}

// DisarmMaintenanceRestoreUnit unlinks the exact owned boot enablement after
// restoration. The sealed unit and plan remain available as evidence.
func (store *Store) DisarmMaintenanceRestoreUnit(ctx context.Context, plan upgrade.MaintenanceJournal) error {
	return store.withMaintenanceRestoreUnit(ctx, plan, false, store.disarmMaintenanceRestoreUnit)
}

func (store *Store) withMaintenanceRestoreUnit(ctx context.Context, plan upgrade.MaintenanceJournal,
	verifyExecutable bool, action func(context.Context, *os.Root, string, string) error,
) error {
	if store.uid != 0 || plan.Phase != upgrade.MaintenanceArmed {
		return phaseConflict()
	}
	if err := plan.Validate(); err != nil {
		return err
	}
	name, err := upgrade.MaintenanceRestoreUnitName(plan.OperationID)
	if err != nil {
		return err
	}
	unlock, err := store.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	sealed, err := store.LoadMaintenancePlan(ctx, plan.OperationID)
	if err != nil {
		return err
	}
	if !sealed.SameOperation(plan) {
		return phaseConflict()
	}
	if verifyExecutable {
		if _, err := store.Inspect(ctx, sealed.RepairRelease); err != nil {
			return err
		}
	}
	root, err := openAbsoluteRoot(ctx, maintenanceSystemdRoot, 0)
	if err != nil {
		return err
	}
	defer root.Close()
	return action(ctx, root, name, maintenanceRestoreUnitContents(sealed))
}

func maintenanceRestoreUnitContents(plan upgrade.MaintenanceJournal) string {
	executable := upgrade.ReleaseDirectory + "/releases/" + string(plan.RepairRelease)[7:] + "/controller"
	return "[Unit]\nDescription=Restore the Groundplane Controller after maintenance\n" +
		"Wants=docker.service\nAfter=docker.service\nRequiresMountsFor=" + upgrade.ReleaseDirectory + "\n" +
		"StartLimitIntervalSec=0\n\n[Service]\nType=oneshot\nUser=root\nExecStart=" + executable + " " +
		upgrade.MaintenanceRestoreFlag + " " + plan.OperationID + "\n" +
		"Restart=on-failure\nRestartSec=3s\nTimeoutStartSec=" + strconv.Itoa(upgrade.RecoveryReserveSeconds+15) + "s\n" +
		"KillMode=control-group\nUMask=0077\nNoNewPrivileges=yes\n\n[Install]\nWantedBy=multi-user.target\n"
}

func (store *Store) installMaintenanceRestoreUnit(ctx context.Context, root *os.Root, name, contents string) error {
	if err := store.requireMaintenanceRestoreUnit(ctx, root, name, contents); errors.Is(err, fs.ErrNotExist) {
		if err := store.publishMaintenanceRestoreUnit(ctx, root, name, contents); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if err := store.requireMaintenanceRestoreUnit(ctx, root, name, contents); err != nil {
		return err
	}
	// Commit the unit before enabling it on boot.
	if err := syncDirectory(root); err != nil {
		return err
	}
	if err := root.Mkdir(maintenanceWants, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return fileError(err)
	}
	wants, err := store.openMaintenanceWants(ctx, root)
	if err != nil {
		return err
	}
	defer wants.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := wants.Symlink("../"+name, name); err != nil && !errors.Is(err, fs.ErrExist) {
		return fileError(err)
	}
	if err := store.requireMaintenanceEnableLink(ctx, wants, name); err != nil {
		return err
	}
	if err := syncDirectory(wants); err != nil {
		return err
	}
	return syncDirectory(root)
}

func (store *Store) verifyMaintenanceRestoreUnit(ctx context.Context, root *os.Root, name, contents string) error {
	if err := store.requireMaintenanceRestoreUnit(ctx, root, name, contents); err != nil {
		return err
	}
	wants, err := store.openMaintenanceWants(ctx, root)
	if err != nil {
		return err
	}
	defer wants.Close()
	return store.requireMaintenanceEnableLink(ctx, wants, name)
}

func (store *Store) disarmMaintenanceRestoreUnit(ctx context.Context, root *os.Root, name, contents string) error {
	if err := store.requireMaintenanceRestoreUnit(ctx, root, name, contents); err != nil {
		return err
	}
	wants, err := store.openMaintenanceWants(ctx, root)
	if errors.Is(err, fs.ErrNotExist) {
		return syncDirectory(root)
	}
	if err != nil {
		return err
	}
	defer wants.Close()
	if err := store.requireMaintenanceEnableLink(ctx, wants, name); errors.Is(err, fs.ErrNotExist) {
		return syncDirectory(wants)
	} else if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := wants.Remove(name); err != nil {
		return fileError(err)
	}
	return syncDirectory(wants)
}

func (store *Store) openMaintenanceWants(ctx context.Context, root *os.Root) (*os.Root, error) {
	wants, err := openDirectory(ctx, root, maintenanceWants)
	if err != nil {
		return nil, err
	}
	if err := trustedAncestor(ctx, wants, store.uid); err != nil {
		_ = wants.Close()
		return nil, err
	}
	return wants, nil
}

func (store *Store) requireMaintenanceRestoreUnit(ctx context.Context, root *os.Root, name, contents string) error {
	raw, err := store.read(ctx, root, name, int64(len(contents)))
	if err != nil {
		return err
	}
	if string(raw) != contents {
		return unsafeFile()
	}
	return nil
}

func (store *Store) requireMaintenanceEnableLink(ctx context.Context, wants *os.Root, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := wants.Lstat(name)
	if err != nil {
		return fileError(err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != store.uid || stat.Nlink != 1 || info.Mode()&os.ModeSymlink == 0 {
		return unsafeFile()
	}
	target, err := wants.Readlink(name)
	if err != nil {
		return fileError(err)
	}
	if target != "../"+name {
		return unsafeFile()
	}
	return nil
}

func (store *Store) publishMaintenanceRestoreUnit(ctx context.Context, root *os.Root, name, contents string) error {
	staged := ".maintenance-restore-" + rand.Text()
	defer root.Remove(staged) // Only removes this invocation's unpublished private leaf.
	if err := store.atomicWrite(ctx, root, staged, 0o444, func(output io.Writer) error {
		_, err := io.WriteString(output, contents)
		return fileError(err)
	}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	directory, err := root.Open(".")
	if err != nil {
		return fileError(err)
	}
	defer directory.Close()
	fd := int(directory.Fd())
	if err := unix.Renameat2(fd, staged, fd, name, unix.RENAME_NOREPLACE); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return fileError(err)
		}
		return fileError(root.Remove(staged))
	}
	return nil
}
