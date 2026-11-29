package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

const remoteCertificateStateLimit = 32 << 10

type remoteCertificateState struct {
	Identity remotehost.Identity    `json:"identity"`
	Active   *remoteCertificatePair `json:"active,omitempty"`
	Pending  *remoteCertificateCSR  `json:"pending,omitempty"`
}

type remoteCertificatePair struct {
	Seed        []byte `json:"seed"`
	Certificate []byte `json:"certificate"`
}

type remoteCertificateCSR struct {
	Seed []byte `json:"seed"`
	DER  []byte `json:"csr"`
}

func (state remoteCertificateState) destroy() {
	if state.Active != nil {
		clear(state.Active.Seed)
	}
	if state.Pending != nil {
		clear(state.Pending.Seed)
	}
}

type remoteCertificateStore struct {
	directory string
	identity  remotehost.Identity
}

func (store remoteCertificateStore) name() string {
	return "remote-certificate-" + store.identity.AgentID + "-" + strconv.FormatUint(
		store.identity.Generation,
		10,
	) + ".json"
}

func (store remoteCertificateStore) openDirectory() (*os.File, error) {
	if !store.identity.Valid() || !filepath.IsAbs(store.directory) ||
		filepath.Clean(store.directory) != store.directory {
		return nil, invalidRemoteCertificateState()
	}
	fd, err := unix.Openat2(unix.AT_FDCWD, store.directory, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, errs.Wrap(errs.KindStateConflict, err)
	}
	var stat unix.Stat_t
	err = unix.Fstat(fd, &stat)
	if err != nil || stat.Uid != uint32(os.Geteuid()) || stat.Mode&0o7777 != 0o700 {
		_ = unix.Close(fd)
		return nil, invalidRemoteCertificateState()
	}
	return os.NewFile(uintptr(fd), store.directory), nil
}

func (store remoteCertificateStore) read() (remoteCertificateState, error) {
	directory, err := store.openDirectory()
	if err != nil {
		return remoteCertificateState{}, err
	}
	defer directory.Close()
	fd, err := unix.Openat(
		int(directory.Fd()),
		store.name(),
		unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC,
		0,
	)
	if errors.Is(err, fs.ErrNotExist) {
		return remoteCertificateState{Identity: store.identity}, nil
	}
	if err != nil {
		return remoteCertificateState{}, errs.Wrap(errs.KindStateConflict, err)
	}
	file := os.NewFile(uintptr(fd), store.name())
	defer file.Close()
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil || stat.Uid != uint32(os.Geteuid()) || stat.Nlink != 1 ||
		stat.Mode&(unix.S_IFMT|0o7777) != unix.S_IFREG|0o600 || stat.Size <= 0 || stat.Size > remoteCertificateStateLimit {
		return remoteCertificateState{}, invalidRemoteCertificateState()
	}
	raw, err := io.ReadAll(io.LimitReader(file, remoteCertificateStateLimit+1))
	defer clear(raw)
	if err != nil || len(raw) > remoteCertificateStateLimit {
		return remoteCertificateState{}, invalidRemoteCertificateState()
	}
	var state remoteCertificateState
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&state) != nil || decoder.Decode(&json.RawMessage{}) != io.EOF ||
		state.Identity != store.identity || state.Active == nil && state.Pending == nil {
		state.destroy()
		return remoteCertificateState{}, invalidRemoteCertificateState()
	}
	return state, nil
}

func (store remoteCertificateStore) write(ctx context.Context, state remoteCertificateState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := json.Marshal(state)
	defer clear(raw)
	if err != nil || len(raw) > remoteCertificateStateLimit {
		return invalidRemoteCertificateState()
	}
	directory, err := store.openDirectory()
	if err != nil {
		return err
	}
	defer directory.Close()
	dir := int(directory.Fd())
	target := store.name()
	next := target + ".next"
	// An interrupted single-owner write leaves an unpublished next file.
	if err := unix.Unlinkat(dir, next, 0); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return errs.Wrap(errs.KindStateConflict, err)
	}
	fd, err := unix.Openat(
		dir, next, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600,
	)
	if err != nil {
		return errs.Wrap(errs.KindStateConflict, err)
	}
	file := os.NewFile(uintptr(fd), next)
	_, writeErr := file.Write(raw)
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return errs.Wrap(errs.KindStateConflict, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := unix.Renameat(dir, next, dir, target); err != nil {
		return errs.Wrap(errs.KindStateConflict, err)
	}
	if err := directory.Sync(); err != nil {
		return errs.Wrap(errs.KindStateConflict, err)
	}
	return nil
}

func invalidRemoteCertificateState() error {
	return errs.New(errs.KindStateConflict, "remote Agent certificate state is invalid")
}
