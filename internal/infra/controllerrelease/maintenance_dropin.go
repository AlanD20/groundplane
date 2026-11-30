package controllerrelease

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
)

const maintenanceDropInContents = "[Unit]\nConditionPathExists=!" + upgrade.MaintenanceFencePath + "\n"

// InstallMaintenanceDropIn persists the fixed startup condition. The caller
// must reload systemd and verify the effective condition before using the fence.
func (store *Store) InstallMaintenanceDropIn(ctx context.Context) error {
	if store.uid != 0 {
		return unsafeFile()
	}
	path := filepath.Dir(upgrade.MaintenanceDropIn)
	parent, err := openAbsoluteRoot(ctx, filepath.Dir(path), 0)
	if err != nil {
		return err
	}
	defer parent.Close()
	return store.installMaintenanceDropIn(ctx, parent)
}

func (store *Store) installMaintenanceDropIn(ctx context.Context, parent *os.Root) error {
	if err := trustedAncestor(ctx, parent, store.uid); err != nil {
		return err
	}
	name := filepath.Base(filepath.Dir(upgrade.MaintenanceDropIn))
	if err := parent.Mkdir(name, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return fileError(err)
	}
	root, err := openDirectory(ctx, parent, name)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := trustedAncestor(ctx, root, store.uid); err != nil {
		return err
	}
	if err := store.ensureMaintenanceDropIn(ctx, root); err != nil {
		return err
	}
	return syncDirectory(parent)
}

func (store *Store) ensureMaintenanceDropIn(ctx context.Context, root *os.Root) error {
	name := filepath.Base(upgrade.MaintenanceDropIn)
	read := func() ([]byte, error) {
		return store.read(ctx, root, name, int64(len(maintenanceDropInContents)))
	}
	raw, err := read()
	if errors.Is(err, fs.ErrNotExist) {
		staged := ".maintenance-" + rand.Text()
		defer root.Remove(staged) // Only removes this unpublished private leaf after a failed rename.
		if err := store.atomicWrite(ctx, root, staged, 0o444, func(output io.Writer) error {
			_, err := io.WriteString(output, maintenanceDropInContents)
			return fileError(err)
		}); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		directory, openErr := root.Open(".")
		if openErr != nil {
			return fileError(openErr)
		}
		defer directory.Close()
		fd := int(directory.Fd())
		if err := unix.Renameat2(fd, staged, fd, name, unix.RENAME_NOREPLACE); err != nil {
			if !errors.Is(err, fs.ErrExist) {
				return fileError(err)
			}
			if err := root.Remove(staged); err != nil {
				return fileError(err)
			}
		}
		raw, err = read()
	}
	if err != nil {
		return err
	}
	if string(raw) != maintenanceDropInContents {
		return unsafeFile()
	}
	return syncDirectory(root)
}
