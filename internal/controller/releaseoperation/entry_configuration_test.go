package releaseoperation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/dotenvfile"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
)

// First Deploy must prepare both required dotenv tiers before Compose startup,
// even when the previous Blueprint never reached its file materialization step.
func TestPublishFirstBlueGreenCapturesRequiredEntryFiles(t *testing.T) {
	testPublishFirstBlueGreen(t, false, false, true)
}

const releaseTestEntryContent = "QA_MARKER=\"frozen\"\n"

type publicationEntryFiles struct {
	t     *testing.T
	entry entries.Record
}

func (resolver publicationEntryFiles) ResolveTaskMaterializationSource(_ context.Context, environmentID string,
	source taskmaterialization.Source,
) ([]byte, error) {
	if environmentID != resolver.entry.EnvironmentID || source.Kind != taskmaterialization.SourceGeneratedEnvironment ||
		source.GeneratedEnvironment == nil {
		resolver.t.Fatal("unexpected release dotenv authority")
	}
	values := source.GeneratedEnvironment.Values
	if len(values) == 0 {
		return dotenvfile.Render(nil)
	}
	if len(values) != 1 || values[0].Name != resolver.entry.Entry.Key ||
		values[0].Value != (taskmaterialization.EntryValueReference{
			EntryID: resolver.entry.Entry.ID, ValueGenerationID: resolver.entry.CurrentValueGenerationID, Storage: taskmaterialization.EntryValueStorageSecret,
		}) ||
		values[0].Secret != nil {
		resolver.t.Fatal("release resolved newer or foreign Entry authority")
	}
	return dotenvfile.Render([]dotenvfile.Value{{Name: resolver.entry.Entry.Key, Content: []byte("frozen")}})
}

func proveRequiredEntryFiles(t *testing.T, store *directPublicationStore, capture runtimeconfiguration.WorkCapture) {
	t.Helper()
	container, err := runtimeconfiguration.New(store)
	if err != nil {
		t.Fatal(err)
	}
	current, err := container.LoadRetained(t.Context(), capture.Current)
	if err != nil {
		t.Fatal(err)
	}
	if capture.Prior != nil || len(current.Files) != 2 || !slices.Equal(capture.Destinations, []string{
		environmentfile.EnvFileName(
			current.EnvironmentID,
		), environmentfile.ServiceEnvFileName(current.EnvironmentID, "api"),
	}) {
		t.Fatal("first Release did not select both required files against prior absence")
	}
	wantContent := []string{"", releaseTestEntryContent}
	for i, file := range current.Files {
		digest := sha256.Sum256([]byte(wantContent[i]))
		if file.Destination != capture.Destinations[i] || file.SHA256 != hex.EncodeToString(digest[:]) ||
			file.Length != uint64(
				len(wantContent[i]),
			) || file.Mode != 0600 || file.Source.Kind != taskmaterialization.SourceGeneratedEnvironment {
			t.Fatal("release captured invalid generated file metadata")
		}
	}
}
