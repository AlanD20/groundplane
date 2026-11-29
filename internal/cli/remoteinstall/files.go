package remoteinstall

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func openConfig(directory string) (*os.File, error) {
	parent := filepath.Dir(directory)
	if err := os.Mkdir(parent, 0755); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, errs.Wrap(errs.KindValidationFailed, err)
	}
	if err := trustedParents(parent); err != nil {
		return nil, err
	}
	if err := os.Mkdir(directory, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, errs.Wrap(errs.KindValidationFailed, err)
	}
	return lockConfig(directory)
}

func lockConfig(directory string) (*os.File, error) {
	handle, err := os.OpenFile(directory, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_DIRECTORY, 0)
	if err != nil {
		return nil, errs.Wrap(errs.KindValidationFailed, err)
	}
	var ownership unix.Stat_t
	err = unix.Fstat(int(handle.Fd()), &ownership)
	if err != nil || ownership.Uid != 0 || ownership.Mode&0777 != 0700 {
		handle.Close()
		return nil, errs.New(errs.KindValidationFailed, "Remote Agent config must be a root-owned 0700 directory")
	}
	if err := unix.Flock(int(handle.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		handle.Close()
		return nil, errs.New(errs.KindStateConflict, "Another Agent registration is using this directory")
	}
	return handle, nil
}

func trustedParents(path string) error {
	for {
		var ownership unix.Stat_t
		if err := unix.Lstat(path, &ownership); err != nil || ownership.Uid != 0 ||
			ownership.Mode&unix.S_IFMT != unix.S_IFDIR || ownership.Mode&0022 != 0 {
			return errs.New(
				errs.KindValidationFailed,
				"Installer and Agent config parents must be protected root-owned directories",
			)
		}
		if parent := filepath.Dir(path); parent == path {
			return nil
		} else {
			path = parent
		}
	}
}

func readPrivate(path string, limit int64) ([]byte, error) {
	data, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer data.Close()
	var stat unix.Stat_t
	if err := unix.Fstat(int(data.Fd()), &stat); err != nil || stat.Uid != 0 ||
		stat.Mode&unix.S_IFMT != unix.S_IFREG || stat.Mode&0777 != 0600 || stat.Nlink != 1 ||
		stat.Size == 0 || stat.Size > limit {
		return nil, errs.New(
			errs.KindValidationFailed,
			"Agent registration file must be a bounded root-owned 0600 regular file",
		)
	}
	raw, err := io.ReadAll(io.LimitReader(data, limit+1))
	if err != nil || int64(len(raw)) != stat.Size {
		clear(raw)
		return nil, errs.New(errs.KindStateConflict, "Agent registration file changed during the read")
	}
	return raw, nil
}

// persistPrivate creates complete files atomically under the config directory
// lock. Identical content is an idempotent replay. Existing files are preserved.
func persistPrivate(directory *os.File, path string, raw []byte) error {
	existing, err := readPrivate(path, maximumReply)
	if err == nil {
		defer clear(existing)
		if !bytes.Equal(raw, existing) {
			return errs.New(errs.KindStateConflict, "Existing Agent credentials differ from this registration")
		}
		return directory.Sync()
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	stage, err := os.CreateTemp(filepath.Dir(path), ".remote-agent-*")
	if err != nil {
		return err
	}
	defer os.Remove(stage.Name())
	_, writeErr := stage.Write(raw)
	if writeErr == nil {
		writeErr = stage.Sync()
	}
	err = errors.Join(writeErr, stage.Close())
	if err != nil {
		return err
	}
	if err := unix.Renameat2(unix.AT_FDCWD, stage.Name(), unix.AT_FDCWD, path, unix.RENAME_NOREPLACE); err != nil {
		return err
	}
	return directory.Sync()
}

func localRequest(directory *os.File) ([]byte, ed25519.PublicKey, error) {
	keyPath := filepath.Join(directory.Name(), "agent-key.pem")
	raw, err := readPrivate(keyPath, 4096)
	if errors.Is(err, os.ErrNotExist) {
		if _, err := os.Lstat(filepath.Join(directory.Name(), "agent.csr.pem")); !errors.Is(err, os.ErrNotExist) {
			return nil, nil, errs.New(
				errs.KindStateConflict,
				"Agent certificate request exists but its private key is missing",
			)
		}
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, nil, err
		}
		defer clear(key)
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			return nil, nil, err
		}
		defer clear(der)
		raw = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
		if err := persistPrivate(directory, keyPath, raw); err != nil {
			clear(raw)
			return nil, nil, err
		}
	} else if err != nil {
		return nil, nil, err
	}
	defer clear(raw)
	block, rest := pem.Decode(raw)
	if block == nil || block.Type != "PRIVATE KEY" || len(bytes.TrimSpace(rest)) != 0 {
		return nil, nil, invalidCredentials()
	}
	defer clear(block.Bytes)
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	key, ok := parsed.(ed25519.PrivateKey)
	if err != nil || !ok {
		return nil, nil, invalidCredentials()
	}
	defer clear(key)
	public, ok := key.Public().(ed25519.PublicKey)
	if !ok {
		return nil, nil, invalidCredentials()
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		return nil, nil, err
	}
	csr := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})
	if err := persistPrivate(directory, filepath.Join(directory.Name(), "agent.csr.pem"), csr); err != nil {
		return nil, nil, err
	}
	return csr, public, nil
}

func invalidCredentials() error {
	return errs.New(errs.KindValidationFailed, "Remote Agent credential or Controller address is invalid")
}

func isRootOwned(info os.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Uid == 0
}
