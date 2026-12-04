package consolerelease

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestPairedConsoleTrialSurvivesControllerRestartAndPromotion(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "console")
	oldAPI, newAPI := []byte("old-api"), []byte("new-api")
	predecessor := bindTrialTestStore(t, root, oldAPI)
	// UP-08: bootstrap must not prove source compatibility from its release label.
	if release, commit, ok := predecessor.CurrentSource(); release != "console/v0.0.1" || commit != "" || ok {
		t.Fatalf("bootstrap source = (%q, %q, %t), want release label without source proof", release, commit, ok)
	}
	original := readTrialTestFile(t, filepath.Join(root, activeReceiptName))
	artifact := stageTrialTestArtifact(t, predecessor, newAPI, "console/v0.0.2", "candidate")
	controller := upgrade.Hash([]byte("candidate Controller"))
	task := ids.New(ids.KindTask)
	if err := predecessor.SelectTrial(task, controller, artifact); err == nil {
		t.Fatal("predecessor accepted trial matching only the incoming API")
	}

	candidate := bindTrialTestStore(t, root, newAPI)
	if _, err := candidate.Assets(); err == nil {
		t.Fatal("mismatched predecessor assets served before native trial")
	}
	if release, commit, ok := candidate.CurrentSource(); release != "" || commit != "" || ok {
		t.Fatalf("API-incompatible source = (%q, %q, %t), want unavailable", release, commit, ok)
	}
	if err := candidate.VerifyTrial(task, controller, artifact); err == nil {
		t.Fatal("proved a trial that was never selected")
	}
	if err := candidate.SelectTrial(task, controller, artifact); err != nil {
		t.Fatal(err)
	}
	assets, err := candidate.Assets()
	if err != nil {
		t.Fatal(err)
	}
	assertTestAsset(t, assets, "index.html", "candidate")
	assertTestAsset(t, assets, "assets/app-11111111.js", "old-js")
	if active, _ := candidate.Current(); active != artifact {
		t.Fatal("trial is not the effective selection")
	}
	candidateSource := strings.Repeat("a", 40)
	if release, commit, ok := candidate.CurrentSource(); !ok ||
		release != artifact.Release || commit != candidateSource {
		t.Fatalf("pending trial source = (%q, %q, %t), want serving trial source", release, commit, ok)
	}
	if err := candidate.SelectTrial(ids.New(ids.KindTask), controller, artifact); err == nil {
		t.Fatal("second Task displaced the effective trial")
	}
	if err := candidate.VerifyTrial(task, upgrade.Hash([]byte("different Controller")), artifact); err == nil {
		t.Fatal("trial proof accepted another Controller")
	}
	if got := readTrialTestFile(t, filepath.Join(root, activeReceiptName)); !bytes.Equal(got, original) {
		t.Fatal("trial selection changed the predecessor receipt")
	}
	if got, err := bindTrialTestStore(t, root, oldAPI).Assets(); err != nil {
		t.Fatal(err)
	} else {
		assertTestAsset(t, got, "index.html", "old-index")
	}
	restarted := bindTrialTestStore(t, root, newAPI)
	if err := restarted.VerifyTrial(task, controller, artifact); err == nil {
		t.Fatal("Bind automatically admitted an unproved shadow")
	}
	shadow := restarted.trialPath(task, false)
	before := readTrialTestFile(t, shadow)
	if err := restarted.SelectTrial(task, controller, artifact); err != nil {
		t.Fatal(err)
	}
	if got := readTrialTestFile(t, shadow); !bytes.Equal(got, before) {
		t.Fatal("same-authority selection rewrote the durable receipt")
	}
	if kind, _ := errs.KindOf(restarted.Activate(context.Background(), artifact)); kind != errs.KindResourceInUse {
		t.Fatalf("ordinary activation must await the native Healthy result, got %v", kind)
	}
	if got := readTrialTestFile(t, filepath.Join(root, activeReceiptName)); !bytes.Equal(got, original) {
		t.Fatal("ordinary activation promoted a Starting trial")
	}

	blocker := filepath.Join(root, ".active-next")
	if err := os.WriteFile(blocker, []byte("interrupted independent write"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := restarted.PromoteTrial(task, controller); err == nil {
		t.Fatal("expected active receipt write refusal")
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(shadow, shadow+".test-unavailable"); err != nil {
		t.Fatal(err)
	}
	if err := restarted.VerifyTrial(task, controller, artifact); err != nil {
		t.Fatalf("post-Healthy proof depended on a second filesystem read: %v", err)
	}
	if kind, _ := errs.KindOf(restarted.Activate(context.Background(), artifact)); kind != errs.KindResourceInUse {
		t.Fatalf("unresolved promotion should still block ordinary selection, got %v", kind)
	}
	if active, _ := restarted.Current(); active != artifact {
		t.Fatal("failed promotion retry displaced the serving Console")
	}
	if err := os.Rename(shadow+".test-unavailable", shadow); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), "console.tar.gz")
	digest := writeTestBundle(t, archive, "console/v0.0.3", APIHash(newAPI), map[string][]byte{
		"index.html": []byte("successor"),
	})
	successor, err := restarted.StageArchive(context.Background(), archive, "console/v0.0.3", digest,
		"0123456789abcdef0123456789abcdef01234567")
	if err != nil {
		t.Fatalf("next Console preparation did not recover the healthy promotion: %v", err)
	}
	if err := restarted.VerifyTrial(task, controller, artifact); err != nil {
		t.Fatalf("promotion discarded the outstanding Work proof: %v", err)
	}
	after := bindTrialTestStore(t, root, newAPI)
	if release, commit, ok := after.CurrentSource(); release != artifact.Release || commit != candidateSource || !ok {
		t.Fatalf("promoted trial source = (%q, %q, %t), want serving trial source", release, commit, ok)
	}
	if restored, err := after.RestoreTrial(task, controller); err != nil || !restored {
		t.Fatalf("restore exact promoted proof: restored=%t err=%v", restored, err)
	}
	if err := after.VerifyTrial(task, controller, artifact); err != nil {
		t.Fatal(err)
	}
	after.now = func() time.Time { return time.Unix(2000, 0).UTC() }
	if err := after.Activate(context.Background(), successor); err != nil {
		t.Fatalf("completed trial blocked later selection: %v", err)
	}
	latest := bindTrialTestStore(t, root, newAPI)
	if restored, err := latest.RestoreTrial(task, controller); err != nil || restored {
		t.Fatalf("historical shadow displaced successor: restored=%t err=%v", restored, err)
	}
	if active, _ := latest.Current(); active != successor {
		t.Fatal("restore changed the committed successor")
	}
	if release, commit, ok := latest.CurrentSource(); !ok ||
		release != successor.Release || commit != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("successor source = (%q, %q, %t), want serving successor source", release, commit, ok)
	}
	if err := latest.VerifyTrial(task, controller, artifact); err == nil {
		t.Fatal("historical proof qualified the active successor")
	}
}

func TestPromotedConsoleTrialProtectsUnsettledTaskAfterRestart(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "console")
	api := []byte("shared API")
	store := bindTrialTestStore(t, root, api)
	candidate := stageTrialTestArtifact(t, store, api, "console/v0.0.2", "candidate")
	task := ids.New(ids.KindTask)
	controller := upgrade.Hash([]byte("candidate"))
	if err := store.SelectTrial(task, controller, candidate); err != nil {
		t.Fatal(err)
	}
	if err := store.PromoteTrial(task, controller); err != nil {
		t.Fatal(err)
	}
	reopened := bindTrialTestStore(t, root, api)
	protected := true
	checks := 0
	authorityUnavailable := errors.New("task authority unavailable")
	var authorityErr error
	reopened.SetTrialProtection(
		func(_ context.Context, gotTask string, gotController upgrade.Digest, gotArtifact Artifact) (bool, error) {
			checks++
			if gotTask != task || gotController != controller || gotArtifact != candidate {
				t.Fatal("Store checked different Task or artifact authority")
			}
			return protected, authorityErr
		},
	)
	if restored, err := reopened.RestoreTrial(task, controller); err != nil || !restored {
		t.Fatalf("restore promoted trial: restored=%t err=%v", restored, err)
	}
	archive := filepath.Join(t.TempDir(), "console.tar.gz")
	digest := writeTestBundle(t, archive, "console/v0.0.3", APIHash(api), map[string][]byte{
		"index.html": []byte("successor"),
	})
	stage := func() (Artifact, error) {
		return reopened.StageArchive(ctx, archive, "console/v0.0.3", digest, "0123456789abcdef0123456789abcdef01234567")
	}
	if _, err := stage(); err == nil {
		t.Fatal("archive staging displaced the unsettled Task's protection")
	}
	if kind, _ := errs.KindOf(reopened.Activate(ctx, candidate)); kind != errs.KindResourceInUse {
		t.Fatalf("ordinary activation bypassed the unsettled Task's protection, got %v", kind)
	}
	authorityErr = authorityUnavailable
	if err := reopened.RequireIndependentUpdate(ctx); !errors.Is(err, authorityUnavailable) {
		t.Fatalf("unavailable Task authority did not block admission: %v", err)
	}
	if err := reopened.VerifyTrial(task, controller, candidate); err != nil {
		t.Fatalf("admission failures discarded the proof: %v", err)
	}
	authorityErr = nil
	protected = false
	successor, err := stage()
	if err != nil {
		t.Fatalf("settled Task still blocked staging: %v", err)
	}
	authorityErr = authorityUnavailable
	if err := reopened.Activate(ctx, successor); err != nil {
		t.Fatalf("next activation rechecked a settled Task: %v", err)
	}
	if checks != 4 {
		t.Fatalf("queried Task authority %d times, want 4", checks)
	}
	assets, err := reopened.Assets()
	if err != nil {
		t.Fatal(err)
	}
	assertTestAsset(t, assets, "index.html", "successor")
}

func TestConsoleTrialRestorePreservesSuccessorAfterClockRollback(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "console")
	api := []byte("shared API")
	store := bindTrialTestStore(t, root, api)
	candidate := stageTrialTestArtifact(t, store, api, "console/v0.0.2", "candidate")
	task := ids.New(ids.KindTask)
	controller := upgrade.Hash([]byte("candidate"))
	promotionTime := time.Unix(1200, 0).UTC()
	store.now = func() time.Time { return promotionTime }
	if err := store.SelectTrial(task, controller, candidate); err != nil {
		t.Fatal(err)
	}
	if err := store.PromoteTrial(task, controller); err != nil {
		t.Fatal(err)
	}
	store.now = func() time.Time { return promotionTime.Add(-time.Minute) }
	successor := stageTrialTestArtifact(t, store, api, "console/v0.0.3", "successor")
	if err := store.Activate(context.Background(), successor); err != nil {
		t.Fatal(err)
	}
	reopened := bindTrialTestStore(t, root, api)
	if got := reopened.receipt.ActivatedAt; !got.Equal(promotionTime) {
		t.Errorf("activation time after rollback is %v, want %v", got, promotionTime)
	}
	if restored, err := reopened.RestoreTrial(task, controller); err != nil || restored {
		t.Fatalf("historical trial blocked successor: restored=%t err=%v", restored, err)
	}
	if active, _ := reopened.Current(); active != successor {
		t.Fatal("restart did not preserve the later active Console")
	}
	assets, err := reopened.Assets()
	if err != nil {
		t.Fatal(err)
	}
	assertTestAsset(t, assets, "index.html", "successor")
}

func TestConsoleTrialRestoresAfterActiveWriteBeforeCompletion(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "console")
	api := []byte("shared API")
	store := bindTrialTestStore(t, root, api)
	artifact := stageTrialTestArtifact(t, store, api, "console/v0.0.2", "candidate")
	controller := upgrade.Hash([]byte("candidate"))
	task := ids.New(ids.KindTask)
	if err := store.SelectTrial(task, controller, artifact); err != nil {
		t.Fatal(err)
	}
	next, _, err := planTrialPromotion(store.receipt, store.trial.receipt)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.writeReceipt(next); err != nil {
		t.Fatal(err)
	}
	reopened := bindTrialTestStore(t, root, api)
	if restored, err := reopened.RestoreTrial(task, controller); err != nil || !restored {
		t.Fatalf("restore after ambiguous active write: restored=%t err=%v", restored, err)
	}
	if err := reopened.VerifyTrial(task, controller, artifact); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Activate(context.Background(), artifact); err != nil {
		t.Fatalf("standalone activation failed to finish promotion after exact Healthy restore: %v", err)
	}
	if err := reopened.PromoteTrial(task, controller); err != nil {
		t.Fatalf("retry of completed promotion failed: %v", err)
	}
}

func TestUnusableConsoleTrialKeepsOriginalSelection(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "console")
	api := []byte("shared API")
	store := bindTrialTestStore(t, root, api)
	artifact := stageTrialTestArtifact(t, store, api, "console/v0.0.2", "candidate")
	controller := upgrade.Hash([]byte("candidate"))
	task := ids.New(ids.KindTask)
	active := filepath.Join(root, activeReceiptName)
	before := readTrialTestFile(t, active)
	if err := os.Symlink(active, store.trialPath(task, false)); err != nil {
		t.Fatal(err)
	}
	if err := store.SelectTrial(task, controller, artifact); err == nil {
		t.Fatal("accepted a foreign trial leaf")
	}
	assets, err := store.Assets()
	if err != nil {
		t.Fatal(err)
	}
	assertTestAsset(t, assets, "index.html", "old-index")
	if got := readTrialTestFile(t, active); !bytes.Equal(got, before) {
		t.Fatal("failed trial changed the original receipt")
	}
	// A different Task may proceed after the old Controller ignored the
	// abandoned shadow. Its own ancestry still must match the original.
	nextTask := ids.New(ids.KindTask)
	if err := store.SelectTrial(nextTask, controller, artifact); err != nil {
		t.Fatal(err)
	}
	changed := store.receipt
	changed.ActivatedAt = changed.ActivatedAt.Add(time.Second)
	if err := store.writeReceipt(changed); err != nil {
		t.Fatal(err)
	}
	reopened := bindTrialTestStore(t, root, api)
	if restored, err := reopened.RestoreTrial(nextTask, controller); err == nil || restored {
		t.Fatalf("changed ancestry accepted: restored=%t err=%v", restored, err)
	}
}

func bindTrialTestStore(t *testing.T, root string, api []byte) *Store {
	t.Helper()
	bootstrap := fstest.MapFS{
		"index.html":             &fstest.MapFile{Data: []byte("old-index")},
		"assets/app-11111111.js": &fstest.MapFile{Data: []byte("old-js")},
	}
	store, err := New(root, bootstrap, "console/v0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	store.now = func() time.Time { return time.Unix(1000, 0).UTC() }
	if err := store.BindAPIDocument(api); err != nil {
		t.Fatal(err)
	}
	return store
}

func stageTrialTestArtifact(t *testing.T, store *Store, api []byte, version, body string) Artifact {
	t.Helper()
	artifact, err := store.stageFS(
		fstest.MapFS{"index.html": &fstest.MapFile{Data: []byte(body)}},
		version, strings.Repeat("a", 40), APIHash(api),
	)
	if err != nil {
		t.Fatal(err)
	}
	return artifact
}

func readTrialTestFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
