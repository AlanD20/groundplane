//go:build linux

package mysqlrestorecandidate

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"golang.org/x/sys/unix"
)

func TestMySQLServingCertificatePinsExactPublicFile(t *testing.T) {
	directory := t.TempDir()
	fd, err := unix.Open(directory, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	pemBytes, expectedPin := testMySQLServingCertificate(t, time.Now().Add(time.Hour))
	certificate := filepath.Join(directory, "server-cert.pem")
	if err := os.WriteFile(certificate, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if pin, err := readMySQLServingCertificate(t.Context(), fd); err != nil || pin != expectedPin {
		t.Fatalf("public certificate pin = %x, %v", pin, err)
	}
	other := filepath.Join(directory, "other.pem")
	if err := os.Rename(certificate, other); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(other, certificate); err != nil {
		t.Fatal(err)
	}
	if _, err := readMySQLServingCertificate(t.Context(), fd); err == nil {
		t.Fatal("serving certificate followed a symlink")
	}
}

func TestMySQLPrivateServingCertificateRechecksExactDataVolume(t *testing.T) {
	pemBytes, expected := testMySQLServingCertificate(t, time.Now().Add(time.Hour))
	for _, drift := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		executor, docker, commands := fixtureExecutor()
		request := fixtureRequest()
		launch, boot, err := executor.Prepare(ctx, request, []byte(strings.Repeat("q", 43)), docker.record)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		restored := RestoredEvidence{Boot: boot, LoaderContainerID: strings.Repeat("c", 64),
			CatalogInventorySHA256: request.ExpectedCatalogInventorySHA256}
		certRead := false
		commands.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
			if slicesLast(call.Args) == "stat" {
				if certRead && drift {
					return runner.Result{Stdout: []byte("22 56790 999 999 750\n")}, nil
				}
				return runner.Result{Stdout: []byte("22 56789 999 999 750\n")}, nil
			}
			if !slices.Equal(call.Args[len(call.Args)-3:], []string{"22", "56789", "16384"}) ||
				len(call.Stdin) != 0 || !slices.Contains(call.Args, launch.ContainerID) {
				t.Fatal("private certificate read exceeded its scoped input")
			}
			certRead = true
			return runner.Result{Stdout: bytes.Clone(pemBytes)}, nil
		}
		captured, err := executor.ReadPrivateAccessStorage(ctx, request, launch, restored)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		pin, err := executor.ReadPrivateServingCertificatePin(ctx, request, launch, restored, captured)
		cancel()
		if !certRead || (err != nil) != drift || !drift && pin != expected {
			t.Fatalf("private certificate readback = %x, err %v, drift %t", pin, err, drift)
		}
	}
	expired, _ := testMySQLServingCertificate(t, time.Now().Add(-time.Minute))
	if _, err := parseMySQLServingCertificate(t.Context(), expired); err == nil {
		t.Fatal("expired certificate was accepted before cutover")
	}
}

func testMySQLServingCertificate(t *testing.T, notAfter time.Time) ([]byte, [sha256.Size]byte) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     notAfter,
	}
	leaf, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf}), sha256.Sum256(leaf)
}
