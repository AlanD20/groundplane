package softwarepreparation

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	buildversion "github.com/AlanD20/groundplane/internal/common/version"
)

func TestPublishedControllerBundleSelectsOnlyAuthenticatedNativeMySQLShell(t *testing.T) {
	catalog := testMySQLShellCatalog()
	encoded := mysqlShellJSON(t, catalog)
	version := "0.0.2"
	source := buildversion.BuildProvenance{Kind: string(Release), Commit: strings.Repeat("a", 40)}
	platform := Platform{OS: "linux", Architecture: "arm64"}
	for _, test := range []struct {
		name         string
		member       []byte
		wantSelected bool
		wantFailure  bool
	}{
		{name: "predecessor bundle", member: nil},
		{name: "authenticated catalog", member: encoded, wantSelected: true},
		{name: "changed catalog bytes", member: []byte("{}"), wantFailure: true},
		{name: "oversized catalog", member: make([]byte, mysql84protocol.MaximumReleaseIndexBytes+1), wantFailure: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			bundle := writeMySQLShellTestBundle(t, root, version, source, platform, encoded, test.member)
			extracted, err := extractControllerBundle(bundle, root, version, platform, source)
			if test.wantFailure {
				if err == nil || extracted.mysqlTool != nil {
					t.Fatal("invalid catalog was accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !test.wantSelected {
				if extracted.mysqlTool != nil {
					t.Fatal("predecessor archive manufactured a MySQL image")
				}
				return
			}
			if extracted.mysqlTool == nil || *extracted.mysqlTool != catalog.Images[1] {
				t.Fatal("authenticated native MySQL Shell artifact was not selected")
			}
		})
	}
}

func TestStageMySQLShellUsesExactCapturedManifest(t *testing.T) {
	tool := testMySQLShellCatalog().Images[1]
	fetcher := mysqlShellFetchFunc(
		func(ctx context.Context, plan imagefetch.Plan, report imagefetch.Reporter) (string, error) {
			if plan.Requested != tool.RepositoryDigest || plan.Reference() != tool.RepositoryDigest ||
				plan.Architecture != tool.Architecture || plan.Variant != tool.Variant || plan.ConfigDigest != tool.ConfigDigest {
				t.Fatal("cache staging changed authenticated native image authority")
			}
			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("cache staging did not bound image fetch")
			}
			return strings.Replace(tool.ConfigDigest, "d", "f", 1), report(imagefetch.Progress{})
		},
	)
	if err := stageMySQLShell(t.Context(), fetcher, tool); err == nil {
		t.Fatal("cache staging accepted the wrong configuration digest")
	}
}

func TestSourcePreparationSealsMySQLShellCatalog(t *testing.T) {
	raw := mysqlShellJSON(t, testMySQLShellCatalog())
	input := Input{Source: ResolvedSource{Platform: Platform{OS: "linux", Architecture: "arm64"}},
		ControllerMySQLShellCatalog: raw, ControllerMySQLShellSHA256: sha256Value(raw)}
	if err := validateMySQLShellInput(input, true); err != nil {
		t.Fatal(err)
	}
	if err := validateMySQLShellInput(input, false); err == nil {
		t.Fatal("catalog was accepted for a task without a source Controller")
	}
	input.ControllerMySQLShellCatalog = []byte(strings.Replace(string(raw), "arm64", "amd64", 1))
	if err := validateMySQLShellInput(input, true); err == nil {
		t.Fatal("source build catalog changed after capture")
	}
}

type mysqlShellFetchFunc func(context.Context, imagefetch.Plan, imagefetch.Reporter) (string, error)

func (fn mysqlShellFetchFunc) Fetch(
	ctx context.Context,
	plan imagefetch.Plan,
	report imagefetch.Reporter,
) (string, error) {
	return fn(ctx, plan, report)
}

func writeMySQLShellTestBundle(t *testing.T, root, version string, source buildversion.BuildProvenance,
	platform Platform, expectedCatalog, member []byte,
) string {
	t.Helper()
	binary := []byte("controller")
	files := map[string][]byte{
		"controller": binary, "groundplane": []byte("command"), "openapi.json": []byte("{}"),
		"controller-release.json": mysqlShellJSON(t, controllerupgrade.BuildMetadata{
			Schema: controllerupgrade.ManifestSchema, ControllerSHA256: controllerupgrade.Digest(sha256Value(binary)),
			ControllerVersion: "controller/v" + version, ControllerSource: source, StorageEpoch: 1, ChannelSchema: 1,
		}),
	}
	digests := make(map[string]string, len(files)+1)
	for name, data := range files {
		digests[name] = strings.TrimPrefix(sha256Value(data), "sha256:")
	}
	if member != nil {
		files["mysql84-release.json"] = member
		digests["mysql84-release.json"] = strings.TrimPrefix(sha256Value(expectedCatalog), "sha256:")
	}
	index := testMySQLShellCatalog().Image
	files["bundle.json"] = mysqlShellJSON(t, map[string]any{
		"schema": 1, "version": version, "os": platform.OS, "arch": platform.Architecture, "agent_image": nil,
		"runner_image": index, "postgres_image": index, "postgres_tools_image": index, "files": digests,
	})
	path := filepath.Join(root, "controller.tar.gz")
	raw, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	compressed := gzip.NewWriter(raw)
	bundle := tar.NewWriter(compressed)
	for name, data := range files {
		if err := bundle.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := bundle.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	for _, close := range []func() error{bundle.Close, compressed.Close, raw.Close} {
		if err := close(); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func testMySQLShellCatalog() mysql84protocol.ReleaseIndex {
	const repository = "ghcr.io/test/mysql84-tools@sha256:"
	return mysql84protocol.ReleaseIndex{Schema: 1, Image: repository + strings.Repeat("e", 64),
		Images: []mysql84protocol.ReleaseImage{
			{
				Architecture:     "amd64",
				RepositoryDigest: repository + strings.Repeat("a", 64),
				ConfigDigest:     "sha256:" + strings.Repeat("b", 64),
			},
			{
				Architecture:     "arm64",
				Variant:          "v8",
				RepositoryDigest: repository + strings.Repeat("c", 64),
				ConfigDigest:     "sha256:" + strings.Repeat("d", 64),
			},
		}}
}

func mysqlShellJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
