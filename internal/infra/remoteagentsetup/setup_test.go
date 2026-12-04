package remoteagentsetup

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestManagedCredentialsKeepRegistrationAndRuntimeTrustSeparate(t *testing.T) {
	dir := t.TempDir()
	const address = "10.10.0.5"
	if err := provisionCertificates(dir, address); err != nil {
		t.Fatal(err)
	}
	for name, anchor := range map[string]string{"registration": "registration", "runtime": "runtime-ca"} {
		pair, err := tls.LoadX509KeyPair(filepath.Join(dir, name+".pem"), filepath.Join(dir, name+"-key.pem"))
		if err != nil {
			t.Fatal(err)
		}
		if pair.Leaf.IsCA || !pair.Leaf.IPAddresses[0].Equal(net.ParseIP(address)) {
			t.Fatalf("unexpected %s leaf: %+v", name, pair.Leaf)
		}
		info, err := os.Stat(filepath.Join(dir, name+"-key.pem"))
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("private key mode: %v, %v", info, err)
		}
		if _, err := pair.Leaf.Verify(x509.VerifyOptions{DNSName: address, Roots: loadRoots(t, dir, anchor)}); err != nil {
			t.Fatalf("validate %s: %v", name, err)
		}
		if _, err := pair.Leaf.Verify(x509.VerifyOptions{DNSName: address, Roots: loadRoots(t, dir, "enrollment-ca")}); err == nil {
			t.Fatalf("Agent enrollment CA unexpectedly verifies the %s server", name)
		}
	}
}

func loadRoots(t *testing.T, dir, name string) *x509.CertPool {
	t.Helper()
	pem, err := os.ReadFile(filepath.Join(dir, name+".pem"))
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(pem) {
		t.Fatalf("load %s trust anchor: %v", name, err)
	}
	return roots
}

func TestInterruptedTrialExpiresAndConfirmedSetupSurvivesRestart(t *testing.T) {
	setup := Setup{Path: filepath.Join(t.TempDir(), "controller.yaml")}
	if err := os.Mkdir(setup.directory(), 0o700); err != nil {
		t.Fatal(err)
	}
	record := filepath.Join(setup.directory(), "receipt.json")
	boot, err := readBoot()
	if err != nil {
		t.Fatal(err)
	}
	const address = "10.10.0.5"
	for _, step := range []struct {
		boot      string
		deadline  time.Time
		confirmed bool
		wantState string
		load      bool
	}{
		{boot, time.Now().Add(time.Minute), false, "applying", true},
		{boot, time.Now().Add(-time.Minute), false, "failed", false},
		{"previous-boot", time.Now().Add(time.Minute), false, "failed", false},
		{"previous-boot", time.Now().Add(-time.Minute), true, "ready", true},
	} {
		writeTestReceipt(t, record, receipt{
			Request: Request{ListenAddress: address},
			ID:      ids.New(ids.KindTask), Boot: step.boot, Deadline: step.deadline,
		})
		if step.confirmed {
			if err := writeSynced(filepath.Join(setup.directory(), "confirmed"), nil); err != nil {
				t.Fatal(err)
			}
			setup.Config.RemoteAgent = &config.RemoteControllerTLSConfig{}
			setup.Bootstrap = &config.RemoteAgentBootstrapConfig{
				Listen: address + ":8444", PrivateKey: filepath.Join(setup.directory(), "registration-key.pem"),
			}
		}
		got, err := setup.Status(t.Context())
		if err != nil || got.State != step.wantState {
			t.Fatalf("status = %+v, %v, want %s", got, err, step.wantState)
		}
		path, err := config.RemoteAgentCompanionPath(t.Context(), setup.Path)
		if err != nil || (path != setup.Path) != step.load {
			t.Fatalf("companion = %q, %v, want managed %t", path, err, step.load)
		}
	}
}

func writeTestReceipt(t *testing.T, path string, item receipt) {
	t.Helper()
	data, err := json.Marshal(item)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestFailedNativeStartRestoresPreviousConfiguration(t *testing.T) {
	unit := new(fakeUnit)
	setup := Setup{
		Path: filepath.Join(t.TempDir(), "controller.yaml"), Native: unit,
		BeforeRestart: func(_ context.Context, _ func() error) error { return nil },
	}
	unit.path = setup.Path
	host := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/api/v1/controller/remote-agent-setup" {
			http.NotFound(writer, request)
			return
		}
		_, _ = writer.Write([]byte(`{"state":"applying"}`))
	}))
	defer host.Close()
	setup.Config.Listen.InternalHTTP = strings.TrimPrefix(host.URL, "http://")
	if err := os.Mkdir(setup.pending(), 0o700); err != nil {
		t.Fatal(err)
	}
	boot, err := readBoot()
	if err != nil {
		t.Fatal(err)
	}
	item := receipt{
		Request: Request{ListenAddress: "10.10.0.5"},
		ID:      ids.New(ids.KindTask), Boot: boot, Deadline: time.Now().Add(time.Minute),
	}
	writeTestReceipt(t, filepath.Join(setup.pending(), "receipt.json"), item)
	if err := setup.Activate(t.Context(), ids.New(ids.KindTask)); err == nil || unit.starts != 0 {
		t.Fatalf("mismatched operation touched the native unit: %v", err)
	}
	if err := setup.Activate(t.Context(), item.ID); err == nil {
		t.Fatal("candidate start failure was swallowed")
	}
	state, err := setup.Status(t.Context())
	if err != nil || state.State != "failed" || unit.stops != 2 || unit.starts != 2 || !unit.previous {
		t.Fatalf("previous Controller not restored: state=%+v, unit=%+v, err=%v", state, unit, err)
	}
	if err := setup.Activate(t.Context(), item.ID); err != nil || unit.starts != 2 {
		t.Fatalf("replayed worker restarted the restored Controller: %v", err)
	}
}

type fakeUnit struct {
	path          string
	stops, starts int
	previous      bool
}

func (unit *fakeUnit) VerifyBootstrap(context.Context) error                { return nil }
func (unit *fakeUnit) LaunchRemoteAgentSetup(context.Context, string) error { return nil }
func (unit *fakeUnit) Stop(context.Context) error {
	unit.stops++
	return nil
}
func (unit *fakeUnit) Start(ctx context.Context) error {
	unit.starts++
	path, err := config.RemoteAgentCompanionPath(ctx, unit.path)
	if err != nil {
		return err
	}
	if path != unit.path {
		return errors.New("injected candidate start failure")
	}
	unit.previous = true
	return nil
}

func TestRuntimeReadinessRequiresMutualTLS(t *testing.T) {
	setup := Setup{Path: filepath.Join(t.TempDir(), "controller.yaml")}
	if err := os.Mkdir(setup.directory(), 0o700); err != nil {
		t.Fatal(err)
	}
	const address = "127.0.0.1"
	if err := provisionCertificates(setup.directory(), address); err != nil {
		t.Fatal(err)
	}
	pair, err := tls.LoadX509KeyPair(filepath.Join(setup.directory(), "runtime.pem"),
		filepath.Join(setup.directory(), "runtime-key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	for _, auth := range []tls.ClientAuthType{tls.RequireAndVerifyClientCert, tls.NoClientCert} {
		listener, err := tls.Listen("tcp", address+":0", &tls.Config{
			MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair},
			ClientAuth: auth, ClientCAs: loadRoots(t, setup.directory(), "enrollment-ca"),
			NextProtos: []string{"h2"},
		})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(time.Second))
			_, _ = conn.Write([]byte{0})
		}()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err = setup.checkRuntimeTLS(ctx, address, listener.Addr().String())
		cancel()
		_ = listener.Close()
		<-done
		if (err == nil) != (auth == tls.RequireAndVerifyClientCert) {
			t.Fatalf("readiness with %v: %v", auth, err)
		}
	}
}

func TestPublishedEnrollmentReplayKeepsOriginalPin(t *testing.T) {
	setup := Setup{
		Path: filepath.Join(t.TempDir(), "controller.yaml"), Native: new(fakeUnit),
		ResolveRelease: func(context.Context, string) (string, error) {
			t.Fatal("an admitted release must never be resolved again")
			return "", nil
		},
	}
	if err := os.Mkdir(setup.pending(), 0o700); err != nil {
		t.Fatal(err)
	}
	boot, err := readBoot()
	if err != nil {
		t.Fatal(err)
	}
	key := "agent-release-test"
	want := Request{
		ListenAddress: "10.10.0.5",
		ServerName:    "10.10.0.5",
		AgentRelease:  "agent/v0.0.2",
		AgentImage:    "ghcr.io/aland20/groundplane-agent@sha256:" + strings.Repeat("a", 64),
	}
	writeTestReceipt(t, filepath.Join(setup.pending(), "receipt.json"), receipt{
		Request: want, Key: sha256.Sum256([]byte(key)), ID: ids.New(ids.KindTask),
		Boot: boot, Deadline: time.Now().Add(time.Minute),
	})
	got, err := setup.Enable(
		t.Context(),
		Request{ListenAddress: want.ListenAddress, AgentRelease: want.AgentRelease},
		key,
	)
	if err != nil || got.AgentRelease != want.AgentRelease || got.AgentImage != want.AgentImage ||
		got.State != "applying" {
		t.Fatalf("replayed setup changed its selection: %+v, %v", got, err)
	}
	if _, err := setup.Enable(t.Context(), Request{ListenAddress: want.ListenAddress, AgentRelease: "agent/v0.0.1"}, key); err == nil {
		t.Fatal("the same idempotency key accepted a different release")
	}
}

func TestUpgradedAgentDefaultAndSetupReplay(t *testing.T) {
	const prefix = "ghcr.io/aland20/groundplane-agent@sha256:"
	oldImage := prefix + strings.Repeat("a", 64)
	installedImage := prefix + strings.Repeat("b", 64)
	setup := Setup{
		Path: filepath.Join(t.TempDir(), "controller.yaml"), Native: new(fakeUnit),
		InstalledRelease: func(context.Context) (string, string, bool, error) {
			return installedImage, "agent/v0.0.2", true, nil
		},
	}
	setup.Config.Agent.Image = oldImage
	current, err := setup.Status(t.Context())
	if err != nil || current.AgentRelease != "agent/v0.0.2" || current.AgentImage != installedImage {
		t.Fatalf("status did not follow the installed release: %+v, %v", current, err)
	}

	if err := os.Mkdir(setup.pending(), 0o700); err != nil {
		t.Fatal(err)
	}
	boot, err := readBoot()
	if err != nil {
		t.Fatal(err)
	}
	const key, address = "default-agent-release-test", "10.10.0.5"
	writeTestReceipt(t, filepath.Join(setup.pending(), "receipt.json"), receipt{
		Request: Request{ListenAddress: address, ServerName: address,
			AgentImage: current.AgentImage, AgentRelease: current.AgentRelease},
		DefaultAgent: true, Key: sha256.Sum256([]byte(key)), ID: ids.New(ids.KindTask),
		Boot: boot, Deadline: time.Now().Add(time.Minute),
	})
	setup.InstalledRelease = func(context.Context) (string, string, bool, error) {
		t.Fatal("retry must retain the admitted default even if the installed release changes")
		return "", "", false, nil
	}
	replayed, err := setup.Enable(t.Context(), Request{ListenAddress: address}, key)
	if err != nil || replayed.State != "applying" || replayed.AgentImage != installedImage {
		t.Fatalf("default replay changed its image: %+v, %v", replayed, err)
	}
	if _, err := setup.Enable(t.Context(), Request{ListenAddress: address, AgentImage: installedImage}, key); err == nil {
		t.Fatal("changing the default selector to a custom image should conflict")
	}
}
