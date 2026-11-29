package publicingress

import (
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestPrivateOriginJournalKeepsServingUntilExplicitWithdrawal(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	if err := os.Chmod(path, 0o700); err != nil {
		t.Fatal(err)
	}
	original := PrivateOriginRoute{Token: [32]byte{1}, Revision: 1, Host: "app.example.test", Path: "/app/*",
		ReleaseID: ids.New(ids.KindDeployment), ProxyDigest: strings.Repeat("a", 64),
		Workload: netip.MustParseAddrPort("10.32.0.9:8080"), Serving: true}
	initial := PrivateOriginManifest{Generation: 1, Routes: []PrivateOriginRoute{original}}
	if err := PublishPrivateOriginManifest(ctx, path, 0, initial); err != nil {
		t.Fatal(err)
	}
	if err := PublishPrivateOriginManifest(ctx, path, 0, initial); err != nil {
		t.Fatalf("idempotent publication failed: %v", err)
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	journal, err := OpenPrivateOriginJournal(root)
	if err != nil {
		t.Fatal(err)
	}
	assertServing := func() {
		t.Helper()
		if got, found := journal.LookupPrivateOrigin(ctx, original.Token, original.Revision); !found ||
			got != original {
			t.Fatal("the loaded serving route was lost")
		}
	}
	assertServing()
	active := filepath.Join(path, privateOriginManifestFile)
	retained := filepath.Join(path, "retained")
	if err := os.Rename(active, retained); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(active, []byte(`{"generation":2`), 0o600); err != nil {
		t.Fatal(err)
	}
	assertServing()
	if err := PublishPrivateOriginManifest(ctx, path, 1, PrivateOriginManifest{Generation: 2}); err == nil {
		t.Fatal("replaced a malformed journal without exact predecessor authority")
	}
	if err := os.Rename(retained, active); err != nil {
		t.Fatal(err)
	}
	if err := PublishPrivateOriginManifest(ctx, path, 1, PrivateOriginManifest{Generation: 2}); err != nil {
		t.Fatal(err)
	}
	if _, found := journal.LookupPrivateOrigin(ctx, original.Token, original.Revision); found {
		t.Fatal("still serving a withdrawn publication")
	}
	if err := PublishPrivateOriginManifest(ctx, path, 0, initial); err == nil {
		t.Fatal("recreated withdrawn publication from a stale snapshot")
	}
}
