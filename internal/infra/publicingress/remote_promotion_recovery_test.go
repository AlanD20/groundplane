package publicingress

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestRemotePromotionSettlementRequiresExactLiveAndStartupProof(t *testing.T) {
	for _, scenario := range []struct {
		name         string
		oldStartup   bool
		oldActive    bool
		withdrawn    bool
		sameBytes    bool
		reloadMarker bool
		restoring    bool
		unrecorded   bool
		success      bool
	}{
		{name: "reloaded and startup published before commit", success: true},
		{name: "enabled exact stopped predecessor", withdrawn: true, success: true},
		{name: "same Caddy bytes and next receipt", sameBytes: true, success: true},
		{name: "startup still names predecessor", oldStartup: true},
		{name: "live listener still serves predecessor", oldActive: true},
		{name: "unresolved reload", reloadMarker: true},
		{name: "restoration in progress", restoring: true},
		{name: "unknown first bootstrap", unrecorded: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Chmod(root, 0o700); err != nil {
				t.Fatal(err)
			}
			runtimeID := strings.Repeat("a", 64)
			original := []byte(`{"routes":[]}`)
			next := []byte(`{"routes":[{"example":true}]}`)
			if scenario.sameBytes {
				next = original
			}
			previous, err := capture(Configuration{RuntimeID: runtimeID, Revision: 4, JSON: original})
			if err != nil {
				t.Fatal(err)
			}
			if scenario.withdrawn {
				previous.Withdraw = true
				previous.Digest = ingressexecution.WithdrawalDigest
			}
			candidate, err := capture(Configuration{RuntimeID: runtimeID, Revision: 5, JSON: next})
			if err != nil {
				t.Fatal(err)
			}
			startupBytes, liveBytes := candidate.JSON, candidate.JSON
			if scenario.oldStartup {
				startupBytes = previous.JSON
			}
			if scenario.oldActive {
				liveBytes = previous.JSON
			}
			runtime := &observationRuntime{t: t, expected: candidate.Receipt, loaded: liveBytes}
			store, err := New(root, runtime)
			if err != nil {
				t.Fatal(err)
			}
			stageRemotePromotionFixture(t, store, activation{
				Current: previous, Candidate: &candidate, Restoring: scenario.restoring,
			}, startupBytes, scenario.unrecorded)
			if scenario.reloadMarker {
				if err := os.WriteFile(filepath.Join(root, reloadMarker), []byte("{}"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			startup := filepath.Join(root, StartupFilename)
			before := observationFiles(t, root)
			receipt, err := store.observeRetainedPromotion(t.Context(), previous.Receipt, candidate.Receipt)
			if scenario.success {
				if err != nil || receipt != candidate.Receipt || !runtime.checkedReady {
					t.Fatalf("exact live candidate failed to settle: %v", err)
				}
				state := readActivation(t, store)
				if state.Current.Receipt != candidate.Receipt || state.Candidate != nil || state.Restoring {
					t.Fatalf("candidate was not durably settled: %+v", state)
				}
			} else if err == nil || runtime.checkedReady {
				t.Fatalf("unknown or unresolved candidate settled: %v", err)
			}
			after := observationFiles(t, root)
			for name, prior := range before {
				if name == stateFilename && scenario.success {
					continue
				}
				if !os.SameFile(prior, after[name]) || prior.ModTime() != after[name].ModTime() {
					t.Fatalf("recovery rewrote %s", name)
				}
			}
			got, err := os.ReadFile(startup)
			if err != nil || !bytes.Equal(got, startupBytes) {
				t.Fatalf("recovery changed retained startup bytes: %v", err)
			}
		})
	}
}

func stageRemotePromotionFixture(t *testing.T, store *Store, state activation, startup []byte, unrecorded bool) {
	t.Helper()
	dir, err := store.open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.close()
	if err := dir.replace(StartupFilename, startup); err != nil {
		t.Fatal(err)
	}
	if !unrecorded {
		if err := dir.save(state); err != nil {
			t.Fatal(err)
		}
	}
}
