package remotetls

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func TestManagedGitSelectorPreservesPreviousGenerationUntilReplacementIsComplete(t *testing.T) {
	t.Parallel()
	state := managedGitTestState(t)
	caPath, first, second := managedGitTestCredentials(t)
	owner := uint32(os.Geteuid())
	publish := func(selected tls.Certificate) error {
		return publishManagedGitSelector(t.Context(), state, caPath, selected, owner)
	}
	registry := filepath.Join(state, managedGitDirectory)
	current := filepath.Join(registry, managedGitCurrent)
	digest := sha256.Sum256(first.Certificate[0])
	firstName := managedGitGenerationPrefix + hex.EncodeToString(digest[:])
	if err := publish(first); err != nil {
		t.Fatal(err)
	}
	before := managedGitTestLink(t, current, firstName)
	if err := publish(first); err != nil {
		t.Fatal(err)
	}
	after := managedGitTestLink(t, current, firstName)
	if !os.SameFile(before, after) {
		t.Fatal("idempotent publication replaced the current selector")
	}
	digest = sha256.Sum256(second.Certificate[0])
	secondName := managedGitGenerationPrefix + hex.EncodeToString(digest[:])
	incomplete := filepath.Join(registry, secondName)
	if err := os.Mkdir(incomplete, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := publish(second); err == nil {
		t.Fatal("selected an incomplete generation")
	}
	managedGitTestLink(t, current, firstName)
	managedGitTestPair(t, filepath.Join(registry, firstName), caPath, first)
	if err := os.Remove(incomplete); err != nil {
		t.Fatal(err)
	}
	if err := publish(second); err != nil {
		t.Fatal(err)
	}
	managedGitTestLink(t, current, secondName)
	managedGitTestPair(t, filepath.Join(registry, secondName), caPath, second)
	managedGitTestPair(t, filepath.Join(registry, firstName), caPath, first)
}

func TestManagedGitSelectorRejectsUnsafePathWithoutFollowingIt(t *testing.T) {
	t.Parallel()
	state := managedGitTestState(t)
	caPath, first, _ := managedGitTestCredentials(t)
	owner := uint32(os.Geteuid())
	registry := filepath.Join(state, managedGitDirectory)
	outside := t.TempDir()
	if err := os.Symlink(outside, registry); err != nil {
		t.Fatal(err)
	}
	if err := publishManagedGitSelector(t.Context(), state, caPath, first, owner); err == nil {
		t.Fatal("followed a symlinked registry directory")
	}
	entries, err := os.ReadDir(outside)
	if err != nil || len(entries) != 0 {
		t.Fatalf("outside directory changed: entries=%d err=%v", len(entries), err)
	}
	if err := os.Remove(registry); err != nil {
		t.Fatal(err)
	}
	caLink := filepath.Join(outside, "ca.crt")
	if err := os.Symlink(caPath, caLink); err != nil {
		t.Fatal(err)
	}
	if err := publishManagedGitSelector(t.Context(), state, caLink, first, owner); err == nil {
		t.Fatal("followed a symlinked Controller CA")
	}
	if err := os.Mkdir(registry, 0o700); err != nil {
		t.Fatal(err)
	}
	current := filepath.Join(registry, managedGitCurrent)
	if err := os.Symlink("../outside", current); err != nil {
		t.Fatal(err)
	}
	if err := publishManagedGitSelector(t.Context(), state, caPath, first, owner); err == nil {
		t.Fatal("accepted a traversal target in the selector")
	}
	managedGitTestLink(t, current, "../outside")
}

func TestManagedGitSelectorContinuesAfterLockContention(t *testing.T) {
	t.Parallel()
	state := managedGitTestState(t)
	caPath, first, second := managedGitTestCredentials(t)
	owner := uint32(os.Geteuid())
	if err := publishManagedGitSelector(t.Context(), state, caPath, first, owner); err != nil {
		t.Fatal(err)
	}
	registry := filepath.Join(state, managedGitDirectory)
	current := filepath.Join(registry, managedGitCurrent)
	previous, err := os.Readlink(current)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := os.Open(registry)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	attempt, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- publishManagedGitSelector(attempt, state, caPath, second, owner) }()
	select {
	case err := <-result:
		if kind, _ := errs.KindOf(err); kind != errs.KindRequestUnavailable {
			t.Fatalf("contended selector returned %v, want unavailable", err)
		}
	case <-attempt.Done():
		t.Fatal("publisher waited on the selector lock")
	}
	managedGitTestLink(t, current, previous)
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if err := publishManagedGitSelector(t.Context(), state, caPath, second, owner); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(second.Certificate[0])
	newGeneration := managedGitGenerationPrefix + hex.EncodeToString(digest[:])
	managedGitTestLink(t, current, newGeneration)
	managedGitTestPair(t, filepath.Join(registry, newGeneration), caPath, second)
}

func managedGitTestState(t *testing.T) string {
	t.Helper()
	state := filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	return state
}

func managedGitTestCredentials(t *testing.T) (string, tls.Certificate, tls.Certificate) {
	t.Helper()
	rootPublic, rootKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	root := &x509.Certificate{
		SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true,
		KeyUsage:  x509.KeyUsageCertSign,
		NotBefore: time.Unix(1, 0), NotAfter: time.Unix(100000, 0),
	}
	raw, err := x509.CreateCertificate(rand.Reader, root, root, rootPublic, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "controller-ca.crt")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: raw})
	if err := os.WriteFile(path, pemBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	issue := func(serial int64) tls.Certificate {
		public, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(serial), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			NotBefore: root.NotBefore, NotAfter: root.NotAfter,
		}
		der, err := x509.CreateCertificate(rand.Reader, leaf, root, public, rootKey)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	}
	return path, issue(2), issue(3)
}

func managedGitTestLink(t *testing.T, link, expected string) os.FileInfo {
	t.Helper()
	actual, err := os.Readlink(link)
	if err != nil || actual != expected {
		t.Fatalf("wrong selector target: got %q, want %q, err=%v", actual, expected, err)
	}
	info, err := os.Lstat(link)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

func managedGitTestPair(t *testing.T, directory, caPath string, selected tls.Certificate) {
	t.Helper()
	pair, err := tls.LoadX509KeyPair(filepath.Join(directory, "client.cert"), filepath.Join(directory, "client.key"))
	if err != nil || !bytes.Equal(pair.Certificate[0], selected.Certificate[0]) {
		t.Fatal("published generation does not contain the exact selected certificate and key")
	}
	actualCA, err := os.ReadFile(filepath.Join(directory, "ca.crt"))
	if err != nil {
		t.Fatal(err)
	}
	expectedCA, err := os.ReadFile(caPath)
	if err != nil || !bytes.Equal(actualCA, expectedCA) {
		t.Fatal("published generation does not contain the exact Controller CA")
	}
	for _, name := range managedGitCredentialNames {
		info, err := os.Lstat(filepath.Join(directory, name))
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
			t.Fatalf("incorrect published file mode for %s: %v", name, err)
		}
	}
}
