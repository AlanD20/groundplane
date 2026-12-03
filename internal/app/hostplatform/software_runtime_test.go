package hostplatform

import (
	"path/filepath"
	"testing"
	"testing/fstest"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/internal/infra/consolerelease"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// UP-03: a local development candidate must not replace a Controller whose
// Console is selected in the native release store.
func TestControllerCandidateMustKeepInstalledConsoleStore(t *testing.T) {
	store, err := consolerelease.New(filepath.Join(t.TempDir(), "console"), fstest.MapFS{
		"index.html": {Data: []byte("<!doctype html><title>Groundplane</title>")},
	}, "console/v0.0.2")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.BindAPIDocument([]byte("installed API")); err != nil {
		t.Fatal(err)
	}
	platform := &Platform{dependencies: Dependencies{Console: store}}
	candidate := upgrade.Manifest{ControllerVersion: "dev"}
	err = platform.requireIndependentConsoleUpdate(t.Context(), candidate)
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
		t.Fatalf("unlabelled candidate over installed Console: %v", err)
	}
	candidate.ControllerSource = version.BuildProvenance{
		Kind: "source_ref", Commit: "0123456789abcdef0123456789abcdef01234567",
	}
	if err := platform.requireIndependentConsoleUpdate(t.Context(), candidate); err != nil {
		t.Fatalf("source-identified candidate over installed Console: %v", err)
	}
}
