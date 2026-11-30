package remotetls

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

const (
	managedGitDirectory        = "remote-git-registry"
	managedGitCurrent          = "current"
	managedGitGenerationPrefix = "credentials-"
	managedGitNoLinks          = unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS
)

var managedGitCredentialNames = [...]string{"client.cert", "client.key", "ca.crt"}

// PublishManagedGitSelector publishes the Agent's verified active enrollment
// pair and exact configured Controller trust file for the local Docker daemon.
// The caller owns the enrollment, certificate validation, and rotation policy.
func PublishManagedGitSelector(ctx context.Context, stateDir, caPath string, selected tls.Certificate) error {
	if os.Geteuid() != 0 {
		return invalidManagedGitSelector()
	}
	return publishManagedGitSelector(ctx, stateDir, caPath, selected, 0)
}

func publishManagedGitSelector(
	ctx context.Context,
	stateDir, caPath string,
	selected tls.Certificate,
	owner uint32,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !filepath.IsAbs(stateDir) || filepath.Clean(stateDir) != stateDir ||
		!filepath.IsAbs(caPath) || filepath.Clean(caPath) != caPath {
		return invalidManagedGitSelector()
	}
	credentials, generation, err := managedGitCredentialPEM(caPath, selected)
	if err != nil {
		return err
	}
	defer clear(credentials[1])
	stateFD, err := unix.Openat2(unix.AT_FDCWD, stateDir, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: managedGitNoLinks,
	})
	if err != nil {
		return managedGitSelectorIO(err)
	}
	defer unix.Close(stateFD)
	if err := checkManagedGitDirectory(stateFD, owner); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := unix.Mkdirat(stateFD, managedGitDirectory, 0o700); err != nil && !errors.Is(err, unix.EEXIST) {
		return managedGitSelectorIO(err)
	}
	registry, err := openManagedGitDirectory(stateFD, managedGitDirectory, owner)
	if err != nil {
		return err
	}
	defer registry.Close()
	registryFD := int(registry.Fd())
	if err := unix.Flock(registryFD, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) {
			return errs.New(errs.KindRequestUnavailable, "Managed Git Engine credential selector is busy")
		}
		return managedGitSelectorIO(err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := unix.Fsync(stateFD); err != nil {
		return managedGitSelectorIO(err)
	}
	previous, err := readManagedGitLink(registryFD, owner)
	if err != nil {
		return err
	}
	if previous != "" && previous != generation {
		if err := verifyManagedGitGeneration(registryFD, previous, owner, nil); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := prepareManagedGitGeneration(registryFD, generation, owner, credentials); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if previous == generation {
		return managedGitSelectorIO(unix.Fsync(registryFD))
	}
	return selectManagedGitGeneration(registryFD, previous, generation, owner)
}

func managedGitCredentialPEM(caPath string, selected tls.Certificate) ([][]byte, string, error) {
	ca, err := readManagedGitFile(unix.AT_FDCWD, caPath, nil)
	if err != nil {
		return nil, "", err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) || len(selected.Certificate) == 0 {
		return nil, "", invalidManagedGitSelector()
	}
	var certificates []byte
	for _, der := range selected.Certificate {
		if len(der) == 0 || len(der) > maximumPEMBytes/2 {
			return nil, "", invalidManagedGitSelector()
		}
		certificates = append(certificates, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
		if len(certificates) > maximumPEMBytes {
			return nil, "", invalidManagedGitSelector()
		}
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(selected.PrivateKey)
	if err != nil {
		return nil, "", invalidManagedGitSelector()
	}
	defer clear(keyDER)
	key := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	if _, err := tls.X509KeyPair(certificates, key); err != nil || len(key) > maximumPEMBytes {
		clear(key)
		return nil, "", invalidManagedGitSelector()
	}
	digest := sha256.Sum256(selected.Certificate[0])
	return [][]byte{certificates, key, ca}, managedGitGenerationPrefix + hex.EncodeToString(digest[:]), nil
}

func openManagedGitDirectory(parent int, name string, owner uint32) (*os.File, error) {
	fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, managedGitSelectorIO(err)
	}
	if err := checkManagedGitDirectory(fd, owner); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func checkManagedGitDirectory(fd int, owner uint32) error {
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return managedGitSelectorIO(err)
	}
	if stat.Uid != owner || stat.Mode&(unix.S_IFMT|0o7777) != unix.S_IFDIR|0o700 {
		return invalidManagedGitSelector()
	}
	return nil
}

func readManagedGitLink(parent int, owner uint32) (string, error) {
	var stat unix.Stat_t
	if err := unix.Fstatat(parent, managedGitCurrent, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return "", nil
		}
		return "", managedGitSelectorIO(err)
	}
	if stat.Uid != owner || stat.Mode&unix.S_IFMT != unix.S_IFLNK || stat.Nlink != 1 {
		return "", invalidManagedGitSelector()
	}
	var target [len(managedGitGenerationPrefix) + sha256.Size*2 + 1]byte
	length, err := unix.Readlinkat(parent, managedGitCurrent, target[:])
	if err != nil {
		return "", managedGitSelectorIO(err)
	}
	value := string(target[:length])
	hexDigest, valid := strings.CutPrefix(value, managedGitGenerationPrefix)
	if !valid || len(hexDigest) != sha256.Size*2 || hexDigest != strings.ToLower(hexDigest) {
		return "", invalidManagedGitSelector()
	}
	if _, err := hex.DecodeString(hexDigest); err != nil {
		return "", invalidManagedGitSelector()
	}
	return value, nil
}

func prepareManagedGitGeneration(parent int, generation string, owner uint32, credentials [][]byte) error {
	err := verifyManagedGitGeneration(parent, generation, owner, credentials)
	if !errors.Is(err, unix.ENOENT) {
		return err
	}
	next := ".credentials-" + rand.Text()
	if err := unix.Mkdirat(parent, next, 0o700); err != nil {
		return managedGitSelectorIO(err)
	}
	defer unix.Unlinkat(parent, next, unix.AT_REMOVEDIR)
	directory, err := openManagedGitDirectory(parent, next, owner)
	if err != nil {
		return err
	}
	defer directory.Close()
	fd := int(directory.Fd())
	committed := false
	defer func() {
		if !committed {
			for _, name := range managedGitCredentialNames {
				_ = unix.Unlinkat(fd, name, 0)
			}
		}
	}()
	for index, name := range managedGitCredentialNames {
		if err := writeManagedGitFile(fd, name, credentials[index]); err != nil {
			return err
		}
	}
	if err := directory.Sync(); err != nil {
		return managedGitSelectorIO(err)
	}
	if err := verifyManagedGitGeneration(parent, next, owner, credentials); err != nil {
		return err
	}
	if err := unix.Renameat2(parent, next, parent, generation, unix.RENAME_NOREPLACE); err != nil {
		return managedGitSelectorIO(err)
	}
	committed = true
	return managedGitSelectorIO(unix.Fsync(parent))
}

func verifyManagedGitGeneration(parent int, name string, owner uint32, expected [][]byte) error {
	directory, err := openManagedGitDirectory(parent, name, owner)
	if err != nil {
		return err
	}
	defer directory.Close()
	entries, err := directory.ReadDir(len(managedGitCredentialNames) + 1)
	if err != nil {
		return managedGitSelectorIO(err)
	}
	if len(entries) != len(managedGitCredentialNames) {
		return invalidManagedGitSelector()
	}
	data := make([][]byte, len(managedGitCredentialNames))
	defer func() { clear(data[1]) }()
	for index, path := range managedGitCredentialNames {
		data[index], err = readManagedGitFile(int(directory.Fd()), path, &owner)
		if errors.Is(err, unix.ENOENT) {
			return invalidManagedGitSelector()
		}
		if err != nil {
			return err
		}
		if expected != nil && !bytes.Equal(data[index], expected[index]) {
			return invalidManagedGitSelector()
		}
	}
	if expected == nil {
		pair, err := tls.X509KeyPair(data[0], data[1])
		if err != nil {
			return invalidManagedGitSelector()
		}
		digest := sha256.Sum256(pair.Certificate[0])
		if name != managedGitGenerationPrefix+hex.EncodeToString(digest[:]) {
			return invalidManagedGitSelector()
		}
	}
	return nil
}

func readManagedGitFile(parent int, name string, owner *uint32) ([]byte, error) {
	fd, err := unix.Openat2(parent, name, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_NONBLOCK | unix.O_CLOEXEC,
		Resolve: managedGitNoLinks,
	})
	if err != nil {
		return nil, managedGitSelectorIO(err)
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close()
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return nil, managedGitSelectorIO(err)
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFREG || stat.Size <= 0 || stat.Size > maximumPEMBytes ||
		(owner != nil && (stat.Uid != *owner || stat.Mode&0o7777 != 0o600 || stat.Nlink != 1)) {
		return nil, invalidManagedGitSelector()
	}
	data, err := io.ReadAll(io.LimitReader(file, maximumPEMBytes+1))
	if err != nil || int64(len(data)) != stat.Size {
		clear(data)
		return nil, invalidManagedGitSelector()
	}
	return data, nil
}

func writeManagedGitFile(parent int, name string, data []byte) error {
	fd, err := unix.Openat(parent, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return managedGitSelectorIO(err)
	}
	file := os.NewFile(uintptr(fd), name)
	_, writeErr := file.Write(data)
	var syncErr error
	if writeErr == nil {
		syncErr = file.Sync()
	}
	return managedGitSelectorIO(errors.Join(writeErr, syncErr, file.Close()))
}

func selectManagedGitGeneration(parent int, previous, generation string, owner uint32) error {
	next := ".current-" + rand.Text()
	if err := unix.Symlinkat(generation, parent, next); err != nil {
		return managedGitSelectorIO(err)
	}
	defer unix.Unlinkat(parent, next, 0)
	if err := unix.Fsync(parent); err != nil {
		return managedGitSelectorIO(err)
	}
	if err := unix.Renameat(parent, next, parent, managedGitCurrent); err != nil {
		return managedGitSelectorIO(err)
	}
	actual, err := readManagedGitLink(parent, owner)
	if err == nil && actual != generation {
		err = invalidManagedGitSelector()
	}
	if err = errors.Join(err, unix.Fsync(parent)); err != nil {
		return managedGitSelectorIO(errors.Join(err, restoreManagedGitLink(parent, next, previous)))
	}
	return nil
}

func restoreManagedGitLink(parent int, next, previous string) error {
	if previous == "" {
		return errors.Join(unix.Unlinkat(parent, managedGitCurrent, 0), unix.Fsync(parent))
	}
	if err := unix.Symlinkat(previous, parent, next); err != nil {
		return err
	}
	return errors.Join(unix.Renameat(parent, next, parent, managedGitCurrent), unix.Fsync(parent))
}

func invalidManagedGitSelector() error {
	return errs.New(errs.KindStateConflict, "Managed Git Engine certificate selector has invalid credentials or paths")
}

func managedGitSelectorIO(err error) error {
	if err == nil {
		return nil
	}
	return errs.Wrap(errs.KindStateConflict, err)
}
